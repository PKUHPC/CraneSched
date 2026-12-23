/**
 * Copyright (c) 2025 Peking University and Peking University
 * Changsha Institute for Computing and Digital Economy
 *
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU Affero General Public License as
 * published by the Free Software Foundation, either version 3 of the
 * License, or (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU Affero General Public License for more details.
 *
 * You should have received a copy of the GNU Affero General Public License
 * along with this program.  If not, see <https://www.gnu.org/licenses/>.
 */

package cacctmgr

import (
	"fmt"
	"github.com/PKUHPC/CraneSched/go/internal/util"
	"os"
	"strconv"
	"strings"

	"github.com/alecthomas/participle/v2"
	"github.com/alecthomas/participle/v2/lexer"
)

type CAcctMgrCommand struct {
	Command any `parser:"@@"`
}

type AddCommand struct {
	Action   string           `parser:"@'add'"`
	Entity   *EntityType      `parser:"@@"`
	ID       string           `parser:"( (?! Ident AssignOp) ( @String | @Ident | @Number ) )?"`
	KVParams []*KeyValueParam `parser:"@@*"`
}

type DeleteCommand struct {
	Action   string           `parser:"@'delete'"`
	Entity   *EntityType      `parser:"@@"`
	ID       string           `parser:"( (?! Ident AssignOp) ( @String | @Ident | @Number ) )?"`
	KVParams []*KeyValueParam `parser:"@@*"`
}

type BlockCommand struct {
	Action   string           `parser:"@'block'"`
	Entity   *EntityType      `parser:"@@"`
	ID       string           `parser:"( (?! Ident AssignOp) ( @String | @Ident | @Number ) )?"`
	KVParams []*KeyValueParam `parser:"@@*"`
}

type UnblockCommand struct {
	Action   string           `parser:"@'unblock'"`
	Entity   *EntityType      `parser:"@@"`
	ID       string           `parser:"( (?! Ident AssignOp) ( @String | @Ident | @Number ) )?"`
	KVParams []*KeyValueParam `parser:"@@*"`
}

type ModifyCommand struct {
	Action   string           `parser:"@('modify' | 'update')"`
	Entity   *EntityType      `parser:"@@"`
	KVParams []*KeyValueParam `parser:"@@*"`
	Where    *WhereClause     `parser:"@@?"`
	Set      *SetClause       `parser:"@@?"`
}

type ShowCommand struct {
	Action   string           `parser:"@'show'"`
	Entity   *EntityType      `parser:"@@?"`
	ID       string           `parser:"( (?! Ident AssignOp) ( @String | @Ident | @Number ) )?"`
	Where    *WhereClause     `parser:"@@?"`
	KVParams []*KeyValueParam `parser:"@@*"`
}

type ResetCommand struct {
	Action   string           `parser:"@'reset'"`
	ID       string           `parser:"( (?! Ident AssignOp) ( @String | @Ident | @Number ) )?"`
	KVParams []*KeyValueParam `parser:"@@*"`
}

type EntityType struct {
	Account  bool `parser:"@'account'"`
	User     bool `parser:"| @'user'"`
	Qos      bool `parser:"| @'qos'"`
	Txn      bool `parser:"| @'transaction'"`
	Event    bool `parser:"| @'event'"`
	Wckey    bool `parser:"| @'wckey'"`
	Resource bool `parser:"| @'resource'"`
}

type KeyValueParam struct {
	Key   string `parser:"@Ident"`
	Value string `parser:"( '=' (@String | @Time | @Ident | @Number) | (@String | @Time | @Ident | @Number) )?"`
}

type WhereParam struct {
	Key   string `parser:"@Ident"`
	Value string `parser:"( '=' ( @String | @Time | @Ident | @Number) | @String | @Time | @Ident | @Number )"`
}

type WhereClause struct {
	Where       string        `parser:"@WHERE"`
	WhereParams []*WhereParam `parser:"@@*"`
}

type SetParam struct {
	Key   string `parser:"@Ident"`
	Op    string `parser:"@AssignOp?"`
	Value string `parser:"@(String | Ident | Number)"`
}

type SetClause struct {
	Set       string      `parser:"@SET"`
	SetParams []*SetParam `parser:"@@*"`
}

var CAcctMgrLexer = lexer.MustSimple([]lexer.SimpleRule{
	{Name: "whitespace", Pattern: `\s+`},
	{Name: "SET", Pattern: `set`},
	{Name: "WHERE", Pattern: `where`},
	{Name: "AssignOp", Pattern: `(\+=|\-=|=)`},
	{Name: "String", Pattern: `("[^"]*"|'[^']*'|""|'')`},
	{Name: "Time", Pattern: `(?:~)?[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(?:~)?`},
	// Keep internal hyphens and colons attached to identifiers (without consuming
	// "-=") so hyphenated names like "teama-a" or "123-4abc" and duration values
	// like "1-00:00:00" are parsed as complete tokens without prefix truncation.
	{Name: "Ident", Pattern: `[a-zA-Z0-9](?:[a-zA-Z0-9_\@\.,:\[\]T/]|-+[a-zA-Z0-9_\@\.,:\[\]T/])*`},
	{Name: "Number", Pattern: `[-+]?\d+(\.\d+)?`},
	{Name: "Punct", Pattern: `[-,:]`},
})

var CAcctMgrParser = participle.MustBuild[CAcctMgrCommand](
	participle.Lexer(CAcctMgrLexer),
	participle.Elide("whitespace"),
	participle.Union[any](AddCommand{}, DeleteCommand{}, BlockCommand{}, UnblockCommand{}, ModifyCommand{}, ShowCommand{}, ResetCommand{}),
)

func ParseCAcctMgrCommand(input string) (*CAcctMgrCommand, error) {
	return CAcctMgrParser.ParseString("", input)
}

func (r EntityType) String() string {
	switch {
	case r.Account:
		return "account"
	case r.User:
		return "user"
	case r.Qos:
		return "qos"
	case r.Txn:
		return "transaction"
	case r.Event:
		return "event"
	case r.Wckey:
		return "wckey"
	case r.Resource:
		return "resource"
	default:
		return ""
	}
}

func (c *CAcctMgrCommand) GetAction() string {
	switch cmd := c.Command.(type) {
	case AddCommand:
		return cmd.Action
	case DeleteCommand:
		return cmd.Action
	case BlockCommand:
		return cmd.Action
	case UnblockCommand:
		return cmd.Action
	case ModifyCommand:
		return cmd.Action
	case ShowCommand:
		return cmd.Action
	case ResetCommand:
		return cmd.Action
	default:
		return ""
	}
}

func (c *CAcctMgrCommand) GetEntity() string {
	switch cmd := c.Command.(type) {
	case AddCommand:
		if cmd.Entity != nil {
			return cmd.Entity.String()
		}
	case DeleteCommand:
		if cmd.Entity != nil {
			return cmd.Entity.String()
		}
	case BlockCommand:
		if cmd.Entity != nil {
			return cmd.Entity.String()
		}
	case UnblockCommand:
		if cmd.Entity != nil {
			return cmd.Entity.String()
		}
	case ModifyCommand:
		if cmd.Entity != nil {
			return cmd.Entity.String()
		}
	case ShowCommand:
		if cmd.Entity != nil {
			return cmd.Entity.String()
		}
	}
	return ""
}

func (c *CAcctMgrCommand) GetKVParamValue(key string) string {
	var params []*KeyValueParam

	switch cmd := c.Command.(type) {
	case AddCommand:
		params = cmd.KVParams
	case DeleteCommand:
		params = cmd.KVParams
	case BlockCommand:
		params = cmd.KVParams
	case UnblockCommand:
		params = cmd.KVParams
	case ShowCommand:
		params = cmd.KVParams
	case ResetCommand:
		params = cmd.KVParams
	default:
		return ""
	}

	for _, param := range params {
		if strings.EqualFold(param.Key, key) {
			return unquoteIfQuoted(param.Value)
		}
	}
	return ""
}

// GetFilterValue returns a show filter given either as Key=value or inside a
// where clause, so both the documented and the Slurm-style forms work.
func (c *CAcctMgrCommand) GetFilterValue(key string) string {
	if value := c.GetKVParamValue(key); value != "" {
		return value
	}
	for whereKey, value := range c.GetWhereParams() {
		if strings.EqualFold(whereKey, key) {
			return value
		}
	}
	return ""
}

func (c *CAcctMgrCommand) GetID() string {
	switch cmd := c.Command.(type) {
	case AddCommand:
		return unquoteIfQuoted(cmd.ID)
	case DeleteCommand:
		return unquoteIfQuoted(cmd.ID)
	case BlockCommand:
		return unquoteIfQuoted(cmd.ID)
	case UnblockCommand:
		return unquoteIfQuoted(cmd.ID)
	case ShowCommand:
		return unquoteIfQuoted(cmd.ID)
	case ResetCommand:
		return unquoteIfQuoted(cmd.ID)
	default:
		return ""
	}
}

func (c *CAcctMgrCommand) GetKVMaps() map[string]string {
	kvMap := make(map[string]string)
	var params []*KeyValueParam

	switch cmd := c.Command.(type) {
	case AddCommand:
		params = cmd.KVParams
	case DeleteCommand:
		params = cmd.KVParams
	case BlockCommand:
		params = cmd.KVParams
	case UnblockCommand:
		params = cmd.KVParams
	case ShowCommand:
		params = cmd.KVParams
	case ResetCommand:
		params = cmd.KVParams
	case ModifyCommand:
		params = cmd.KVParams
	default:
		return kvMap
	}

	for _, param := range params {
		kvMap[param.Key] = unquoteIfQuoted(param.Value)
	}
	return kvMap
}

func (c *CAcctMgrCommand) GetWhereParams() map[string]string {
	whereMap := make(map[string]string)

	switch cmd := c.Command.(type) {
	case ModifyCommand:
		if cmd.Where != nil {
			for _, param := range cmd.Where.WhereParams {
				whereMap[param.Key] = unquoteIfQuoted(param.Value)
			}
		}
	case ShowCommand:
		if cmd.Where != nil {
			for _, param := range cmd.Where.WhereParams {
				whereMap[param.Key] = unquoteIfQuoted(param.Value)
			}
		}
	default:
		return nil
	}
	return whereMap
}

func (c *CAcctMgrCommand) GetSetParams() (map[string]string, map[string]string, map[string]string) {
	setMap := make(map[string]string)
	addMap := make(map[string]string)
	deleteMap := make(map[string]string)

	switch cmd := c.Command.(type) {
	case ModifyCommand:
		if cmd.Set == nil {
			return nil, nil, nil
		}
		for _, param := range cmd.Set.SetParams {
			key := param.Key
			value := unquoteIfQuoted(param.Value)
			op := param.Op
			// If no operator is specified, default to "="
			if op == "" {
				op = "="
			}
			if op == "=" {
				setMap[key] = value
			} else if op == "+=" {
				addMap[key] = value
			} else if op == "-=" {
				deleteMap[key] = value
			}
		}
	default:
		return nil, nil, nil
	}
	return setMap, addMap, deleteMap
}

func preParseGlobalFlags(args []string) ([]string, error) {
	remainingArgs := []string{}
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if !strings.HasPrefix(arg, "-") {
			remainingArgs = append(remainingArgs, arg)
			continue
		}

		flagName, flagValue, hasValueInSameArg := strings.Cut(arg, "=")

		switch flagName {
		case "-h", "--help":
			showHelp()
			os.Exit(0)
		case "-v", "-V", "--version":
			fmt.Println(util.Version())
			os.Exit(0)
		case "-J", "--json":
			FlagJson = true
		case "-C", "--config":
			if hasValueInSameArg {
				FlagConfigFilePath = flagValue
			} else if i+1 < len(args) && !strings.HasPrefix(args[i+1], "-") {
				FlagConfigFilePath = args[i+1]
				i++
			} else {
				return nil, fmt.Errorf("flag %s requires a value", flagName)
			}
		case "-p", "--plugin-config":
			if hasValueInSameArg {
				FlagPluginConfigFilePath = flagValue
			} else if i+1 < len(args) && !strings.HasPrefix(args[i+1], "-") {
				FlagPluginConfigFilePath = args[i+1]
				i++
			} else {
				return nil, fmt.Errorf("flag %s requires a value", flagName)
			}
		case "--force", "-f":
			FlagForce = true
		case "--partition-limit", "-P":
			FlagShowPartitionLimit = true
		default:
			// Allow decimal negative numbers (e.g. "MaxJobsPerAccount -1") and
			// spaced delete operators (e.g. "set AllowedQos -=q1") to reach
			// command-specific validation instead of failing as a flag.
			if isDecimalNegativeNumber(arg) || strings.HasPrefix(arg, "-=") {
				remainingArgs = append(remainingArgs, arg)
				continue
			}
			return nil, fmt.Errorf("unknown flag: %s", flagName)
		}
	}
	return remainingArgs, nil
}

func isDecimalNegativeNumber(s string) bool {
	if len(s) < 2 || s[0] != '-' {
		return false
	}
	dotSeen := false
	digitsBeforeDot := 0
	digitsAfterDot := 0
	for i := 1; i < len(s); i++ {
		c := s[i]
		if c == '.' {
			if dotSeen || digitsBeforeDot == 0 {
				return false
			}
			dotSeen = true
			continue
		}
		if c < '0' || c > '9' {
			return false
		}
		if dotSeen {
			digitsAfterDot++
		} else {
			digitsBeforeDot++
		}
	}
	return digitsBeforeDot > 0 && (!dotSeen || digitsAfterDot > 0)
}

func unquoteIfQuoted(s string) string {
	if len(s) >= 2 {
		if (s[0] == '"' && s[len(s)-1] == '"') || (s[0] == '\'' && s[len(s)-1] == '\'') {
			return s[1 : len(s)-1]
		}
	}
	return s
}

func supportsFormatOption(commandArgs []string) bool {
	if len(commandArgs) < 2 || !strings.EqualFold(commandArgs[0], "show") {
		return false
	}
	switch strings.ToLower(commandArgs[1]) {
	case "account", "user", "qos":
		return true
	default:
		return false
	}
}

func getCmdStringByArgs(commandArgs []string) string {
	commandArgs = normalizeShowCommandArgs(commandArgs)
	allowFormat := supportsFormatOption(commandArgs)

	var processedArgs []string
	for _, arg := range commandArgs {
		if arg == "" {
			processedArgs = append(processedArgs, "\"\"")
			continue
		}
		// Extract standalone format=... only for show subcommands that support
		// column formatting; write commands must reject format=... as an error.
		if allowFormat && len(arg) >= len("format=") && strings.EqualFold(arg[:len("format=")], "format=") {
			FlagFormat = arg[len("format="):]
			continue
		}

		if strings.Contains(arg, "=") {
			parts := strings.SplitN(arg, "=", 2)
			key := parts[0]
			value := parts[1]

			if value == "" {
				processedArgs = append(processedArgs, key+"=\"\"")
				continue
			}
			if (strings.HasPrefix(value, "'") && strings.HasSuffix(value, "'")) ||
				(strings.HasPrefix(value, "\"") && strings.HasSuffix(value, "\"")) {
				processedArgs = append(processedArgs, arg)
			} else if strings.Contains(value, " ") {
				processedArgs = append(processedArgs, key+"="+strconv.Quote(value))
			} else {
				processedArgs = append(processedArgs, arg)
			}
		} else if strings.Contains(arg, " ") && !strings.HasPrefix(arg, "'") && !strings.HasPrefix(arg, "\"") {
			processedArgs = append(processedArgs, strconv.Quote(arg))
		} else {
			processedArgs = append(processedArgs, arg)
		}
	}
	cmdStr := strings.Join(processedArgs, " ")
	return cmdStr
}

func normalizeShowCommandArgs(commandArgs []string) []string {
	if len(commandArgs) < 3 || !strings.EqualFold(commandArgs[0], "show") {
		return commandArgs
	}

	if !strings.EqualFold(commandArgs[1], "transaction") {
		return commandArgs
	}

	if strings.EqualFold(commandArgs[2], "where") || !isTxnFilterArg(commandArgs[2]) {
		return commandArgs
	}

	normalizedArgs := make([]string, 0, len(commandArgs)+1)
	normalizedArgs = append(normalizedArgs, commandArgs[:2]...)
	normalizedArgs = append(normalizedArgs, "where")
	normalizedArgs = append(normalizedArgs, commandArgs[2:]...)
	return normalizedArgs
}

func isTxnFilterArg(arg string) bool {
	key := arg
	if strings.Contains(arg, "=") {
		parts := strings.SplitN(arg, "=", 2)
		key = parts[0]
	}

	switch strings.ToLower(key) {
	case "actor", "target", "action", "info", "starttime":
		return true
	default:
		return false
	}
}
