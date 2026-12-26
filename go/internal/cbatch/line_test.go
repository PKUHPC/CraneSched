package cbatch

import (
	"reflect"
	"strings"
	"testing"
)

func TestCLineProcessorNativeValues(t *testing.T) {
	for _, tc := range []struct {
		name, line string
		want       []CbatchArg
	}{
		{"directive only", "#CBATCH", nil},
		{"comment only", "#CBATCH # comment", nil},
		{"required dash values", `#CBATCH --output -result.log -J "-foo"`, []CbatchArg{{"--output", "-result.log"}, {"-J", "-foo"}}},
		{"required option-shaped value", `#CBATCH --output --hold`, []CbatchArg{{"--output", "--hold"}}},
		{"inline dash values", `#CBATCH --output=-result.log -J="-foo"`, []CbatchArg{{"--output", "-result.log"}, {"-J", "-foo"}}},
		{"literal hash", `#CBATCH --output job#1.out --error 'job#2.err' # ignored --hold`, []CbatchArg{{"--output", "job#1.out"}, {"--error", "job#2.err"}}},
		{"leading quoted hash", `#CBATCH -J '#job'`, []CbatchArg{{"-J", "#job"}}},
		{"required hash-leading values", `#CBATCH --output #job.out -o#short.out --hold`, []CbatchArg{{"--output", "#job.out"}, {"-o", "#short.out"}, {"--hold", "true"}}},
		{"boolean before comment", `#CBATCH --hold # ignored --output x`, []CbatchArg{{"--hold", "true"}}},
		{"literal backslashes", `#CBATCH --output C:\work\result.out --error 'C:\work\error.log'`, []CbatchArg{{"--output", `C:\work\result.out`}, {"--error", `C:\work\error.log`}}},
		{"escaped whitespace and literal delimiters", `#CBATCH -J job\ name\#1\"quoted\"\\end`, []CbatchArg{{"-J", `job name\#1\"quoted\"\\end`}}},
		{"quoted backslashes", `#CBATCH -J "C:\work\\name\"quoted\""`, []CbatchArg{{"-J", `C:\work\\name\"quoted\"`}}},
		{"quoted backslash-space", `#CBATCH --output 'dir\ file.out' --error "C:\dir\ err.out"`, []CbatchArg{{"--output", `dir\ file.out`}, {"--error", `C:\dir\ err.out`}}},
		{"single quoted embedded quote", `#CBATCH -J 'a\'b`, []CbatchArg{{"-J", `'a\'b`}}},
		{"trailing literal backslash", `#CBATCH --output result\`, []CbatchArg{{"--output", `result\`}}},
		{"trailing escaped space", "#CBATCH --output result\\ ", []CbatchArg{{"--output", "result "}}},
		{"trailing escaped tab", "#CBATCH --output result\\\t", []CbatchArg{{"--output", "result\t"}}},
		{"multiple quoted options", `#CBATCH -J 'two words' --output="result file.out" --comment=pre"two words"post`, []CbatchArg{{"-J", "two words"}, {"--output", "result file.out"}, {"--comment", `pre"two words"post`}}},
		{"bare JSON", `#CBATCH --extra-attr {"key":"value"}`, []CbatchArg{{"--extra-attr", `{"key":"value"}`}}},
		{"bare JSON spacing and escapes", `#CBATCH --extra-attr { "key": "a \"quote\" and #hash", "path": "C:\\work", "nested": [1, {"x": 2}] } --output result.out`, []CbatchArg{{"--extra-attr", `{ "key": "a \"quote\" and #hash", "path": "C:\\work", "nested": [1, {"x": 2}] }`}, {"--output", "result.out"}}},
		{"inline JSON", `#CBATCH --extra-attr={"key": "two words"} -J next`, []CbatchArg{{"--extra-attr", `{"key": "two words"}`}, {"-J", "next"}}},
		{"outer single quoted JSON", `#CBATCH --extra-attr '{"key": "a \"quote\"", "path": "C:\\work"}'`, []CbatchArg{{"--extra-attr", `{"key": "a \"quote\"", "path": "C:\\work"}`}}},
		{"outer double quoted JSON", `#CBATCH --extra-attr "{\"key\":\"two words\"}"`, []CbatchArg{{"--extra-attr", `{"key":"two words"}`}}},
		{"boolean flags", `#CBATCH --exclusive -H --get-user-env --pod-userns`, []CbatchArg{{"--exclusive", "true"}, {"-H", "true"}, {"--get-user-env", "true"}, {"--pod-userns", "true"}}},
		{"boolean values", `#CBATCH --exclusive=false -H=false --get-user-env false --pod-userns=true`, []CbatchArg{{"--exclusive", "false"}, {"-H", "false"}, {"--get-user-env", "false"}, {"--pod-userns", "true"}}},
		{"explicit empty arguments", `#CBATCH --output= -J "" --signal=`, []CbatchArg{{"--output", ""}, {"-J", ""}, {"--signal", ""}}},
		{"boolean empty value", `#CBATCH --exclusive= --hold`, []CbatchArg{{"--exclusive", ""}, {"--hold", "true"}}},
		{"attached short options", `#CBATCH -N2 -J"two words" -o-output --hold`, []CbatchArg{{"-N", "2"}, {"-J", "two words"}, {"-o", "-output"}, {"--hold", "true"}}},
		{"attached short hash value", `#CBATCH -o#file -J#job`, []CbatchArg{{"-o", "#file"}, {"-J", "#job"}}},
		{"attached short equals", `#CBATCH -N=2 -J="two words" --output=-result.log`, []CbatchArg{{"-N", "2"}, {"-J", "two words"}, {"--output", "-result.log"}}},
		{"negative numeric options", `#CBATCH -N-2 -c -1 --nodes=-3`, []CbatchArg{{"-N", "-2"}, {"-c", "-1"}, {"--nodes", "-3"}}},
		{"boolean attached short value", `#CBATCH -Hfalse --hold false`, []CbatchArg{{"-H", "false"}, {"--hold", "false"}}},
		{"empty attached values", `#CBATCH --output= -J "" -o=`, []CbatchArg{{"--output", ""}, {"-J", ""}, {"-o", ""}}},
		{"resource value before option", `#CBATCH --gres gpu --hold`, []CbatchArg{{"--gres", "gpu"}, {"--hold", "true"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var args []CbatchArg
			var shell []string
			if err := (&cLineProcessor{}).Process(tc.line, &shell, &args); err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(args, tc.want) {
				t.Fatalf("arguments = %#v, want %#v", args, tc.want)
			}
		})
	}
}

func TestCLineProcessorNativeErrors(t *testing.T) {
	for _, tc := range []struct {
		name, line, want string
	}{
		{"missing long argument", "#CBATCH --output", "--output requires an argument"},
		{"missing short argument", "#CBATCH -J", "-J requires an argument"},
		{"comment instead of argument", "#CBATCH --output # comment", "--output requires an argument"},
		{"missing after boolean", "#CBATCH --hold --output", "--output requires an argument"},
		{"missing gres before option", "#CBATCH --gres --hold", "--gres requires an argument"},
		{"missing gres before option with trailing options", "#CBATCH --gres --hold --output result.out", "--gres requires an argument"},
		{"missing gpus before option", "#CBATCH --gpus-per-node --hold", "--gpus-per-node requires an argument"},
		{"missing gpus before option with trailing options", "#CBATCH --gpus-per-node --hold --output result.out", "--gpus-per-node requires an argument"},
		{"detached comment after short option", "#CBATCH -o # comment", "-o requires an argument"},
		{"unclosed quote", `#CBATCH -J "unfinished`, "unmatched"},
		{"unclosed JSON", `#CBATCH --extra-attr {"key": "value"`, "invalid JSON"},
		{"invalid JSON", `#CBATCH --extra-attr {"key": }`, "invalid JSON"},
		{"JSON trailing characters", `#CBATCH --extra-attr {"key":"value"}oops`, "expected whitespace after JSON"},
		{"JSON adjacent option", `#CBATCH --extra-attr={"key":"value"}--hold`, "expected whitespace after JSON"},
		{"unknown option", "#CBATCH --no-such-option=value", "unrecognized directive"},
		{"unexpected word", "#CBATCH stray", "fields out of bound"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var args []CbatchArg
			var shell []string
			err := (&cLineProcessor{}).Process(tc.line, &shell, &args)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error = %v, want %q", err, tc.want)
			}
		})
	}
}

func TestCLineProcessorRejectsNonNativeMarker(t *testing.T) {
	var args []CbatchArg
	var shell []string
	err := (&cLineProcessor{}).Process("#SBATCH --gres=shard:1", &shell, &args)
	if err == nil || !strings.Contains(err.Error(), "invalid batch directive") {
		t.Fatalf("error = %v, want invalid batch directive", err)
	}
	if len(args) != 0 {
		t.Fatalf("arguments = %#v, want none", args)
	}
}
