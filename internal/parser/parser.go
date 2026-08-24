// Package parser turns SQL text into normalized statements and caches
// execution plans keyed on the schema version.
package parser

import (
	"fmt"
	"strconv"
	"strings"

	"dbproxy/internal/model"
)

// Parser converts SQL text into model.Statement values.  It is deliberately
// small and strict: only the statement shapes the proxy supports are accepted.
type Parser struct{}

// New creates a parser.
func New() *Parser {
	return &Parser{}
}

func fields(input string) []string {
	return strings.Fields(input)
}

func expect(input []string, index int, token string) error {
	if index >= len(input) || !strings.EqualFold(input[index], token) {
		return fmt.Errorf("parser: expected %s near %q", token, strings.Join(input[index:], " "))
	}
	return nil
}

func commaSplit(parts []string) []string {
	joined := strings.Join(parts, "")
	items := strings.Split(joined, ",")
	result := make([]string, 0, len(items))
	for _, item := range items {
		if cleaned := strings.TrimSpace(item); cleaned != "" {
			result = append(result, cleaned)
		}
	}
	return result
}

// ParseStatement parses a supported SQL statement.
func (p *Parser) ParseStatement(text string) (model.Statement, error) {
	words := fields(text)
	if len(words) == 0 {
		return model.Statement{}, fmt.Errorf("parser: empty statement")
	}
	kind := strings.ToUpper(words[0])
	switch kind {
	case "SELECT":
		return p.parseSelect(text, words)
	case "INSERT":
		return p.parseInsert(text, words)
	case "UPDATE":
		return p.parseUpdate(text, words)
	case "DELETE":
		return p.parseDelete(text, words)
	case "ALTER":
		return p.parseAlter(text, words)
	default:
		return model.Statement{}, fmt.Errorf("parser: unsupported statement %q", kind)
	}
}

func (p *Parser) parseSelect(text string, words []string) (model.Statement, error) {
	if err := expect(words, 0, "select"); err != nil {
		return model.Statement{}, err
	}
	if len(words) < 4 {
		return model.Statement{}, fmt.Errorf("parser: select needs a column list and FROM")
	}
	fromIndex := -1
	for i := 1; i < len(words); i++ {
		if strings.EqualFold(words[i], "from") {
			fromIndex = i
			break
		}
	}
	if fromIndex < 0 {
		return model.Statement{}, fmt.Errorf("parser: select is missing FROM")
	}
	columns := commaSplit(words[1:fromIndex])
	if len(columns) == 0 {
		return model.Statement{}, fmt.Errorf("parser: select has no columns")
	}
	table := words[fromIndex+1]
	stmt := model.Statement{
		Text:    text,
		Kind:    model.KindSelect,
		Table:   table,
		Columns: columns,
	}
	if err := p.parseWhereAndLimit(words[fromIndex+2:], &stmt); err != nil {
		return model.Statement{}, err
	}
	return stmt, nil
}

func (p *Parser) parseInsert(text string, words []string) (model.Statement, error) {
	if err := expect(words, 0, "insert"); err != nil {
		return model.Statement{}, err
	}
	if len(words) < 5 || !strings.EqualFold(words[1], "into") {
		return model.Statement{}, fmt.Errorf("parser: insert needs INTO table")
	}
	table := words[2]
	valuesIndex := -1
	for i := 3; i < len(words); i++ {
		if strings.EqualFold(words[i], "values") {
			valuesIndex = i
			break
		}
	}
	if valuesIndex < 0 || valuesIndex+1 >= len(words) {
		return model.Statement{}, fmt.Errorf("parser: insert needs VALUES")
	}
	raw := strings.Trim(words[valuesIndex+1], "()")
	parts := strings.Split(raw, ",")
	values := make([]string, 0, len(parts))
	for _, part := range parts {
		part = strings.TrimSpace(part)
		part = strings.Trim(part, "'\"")
		values = append(values, part)
	}
	stmt := model.Statement{Text: text, Kind: model.KindInsert, Table: table, Columns: values}
	if len(values) > 0 {
		stmt.ShardVal = values[0]
	}
	if len(values) > 1 {
		stmt.Value = values[1]
	}
	return stmt, nil
}

func (p *Parser) parseUpdate(text string, words []string) (model.Statement, error) {
	if err := expect(words, 0, "update"); err != nil {
		return model.Statement{}, err
	}
	if len(words) < 3 {
		return model.Statement{}, fmt.Errorf("parser: update needs a table")
	}
	stmt := model.Statement{Text: text, Kind: model.KindUpdate, Table: words[1]}
	if err := p.parseSet(words[2:], &stmt); err != nil {
		return model.Statement{}, err
	}
	return stmt, nil
}

func (p *Parser) parseDelete(text string, words []string) (model.Statement, error) {
	if err := expect(words, 0, "delete"); err != nil {
		return model.Statement{}, err
	}
	if len(words) < 3 || !strings.EqualFold(words[1], "from") {
		return model.Statement{}, fmt.Errorf("parser: delete needs FROM table")
	}
	stmt := model.Statement{Text: text, Kind: model.KindDelete, Table: words[2]}
	if err := p.parseWhereAndLimit(words[3:], &stmt); err != nil {
		return model.Statement{}, err
	}
	return stmt, nil
}

func (p *Parser) parseAlter(text string, words []string) (model.Statement, error) {
	if err := expect(words, 0, "alter"); err != nil {
		return model.Statement{}, err
	}
	if len(words) < 6 {
		return model.Statement{}, fmt.Errorf("parser: alter needs TABLE name ADD COLUMN name")
	}
	if !strings.EqualFold(words[1], "table") {
		return model.Statement{}, fmt.Errorf("parser: alter only supports TABLE")
	}
	table := words[2]
	if !strings.EqualFold(words[3], "add") || !strings.EqualFold(words[4], "column") {
		return model.Statement{}, fmt.Errorf("parser: alter only supports ADD COLUMN")
	}
	column := words[5]
	return model.Statement{
		Text:    text,
		Kind:    model.KindDDL,
		Table:   table,
		Columns: []string{column},
	}, nil
}

func (p *Parser) parseSet(words []string, stmt *model.Statement) error {
	if len(words) < 3 || !strings.EqualFold(words[0], "set") {
		return fmt.Errorf("parser: update needs SET")
	}
	joined := strings.Join(words, " ")
	upper := strings.ToUpper(joined)
	whereAt := strings.Index(upper, " WHERE ")
	setClause := joined
	if whereAt >= 0 {
		setClause = joined[:whereAt]
	}
	pair := strings.SplitN(setClause[len("SET "):], "=", 2)
	if len(pair) != 2 {
		return fmt.Errorf("parser: set clause needs column=value")
	}
	stmt.Columns = []string{strings.TrimSpace(pair[0])}
	value := strings.TrimSpace(pair[1])
	value = strings.Trim(value, "'\"")
	stmt.Value = value
	if whereAt >= 0 {
		return p.parseWhereAndLimit(fields(joined[whereAt+len(" WHERE "):]), stmt)
	}
	return nil
}

func (p *Parser) parseWhereAndLimit(words []string, stmt *model.Statement) error {
	for i := 0; i+1 < len(words); i++ {
		switch strings.ToUpper(words[i]) {
		case "WHERE":
			stmt.WhereCol = words[i+1]
			if i+2 < len(words) && words[i+2] == "=" && i+3 < len(words) {
				stmt.WhereVal = strings.Trim(words[i+3], "'\"")
				i += 3
			} else {
				stmt.WhereVal = stmt.WhereCol
			}
		case "LIMIT":
			value, err := strconv.Atoi(words[i+1])
			if err != nil {
				return fmt.Errorf("parser: bad LIMIT %q", words[i+1])
			}
			stmt.Limit = value
		case "OFFSET":
			value, err := strconv.Atoi(words[i+1])
			if err != nil {
				return fmt.Errorf("parser: bad OFFSET %q", words[i+1])
			}
			stmt.Offset = value
		}
	}
	return nil
}
