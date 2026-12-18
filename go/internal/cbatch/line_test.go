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
		{"literal backslashes", `#CBATCH --output C:\work\result.out --error 'C:\work\error.log'`, []CbatchArg{{"--output", `C:\work\result.out`}, {"--error", `C:\work\error.log`}}},
		{"escaped delimiters", `#CBATCH -J job\ name\#1\"quoted\"\\end`, []CbatchArg{{"-J", `job name#1"quoted"\end`}}},
		{"quoted backslashes", `#CBATCH -J "C:\work\\name\"quoted\""`, []CbatchArg{{"-J", `C:\work\name"quoted"`}}},
		{"single quoted backslash quote", `#CBATCH -J 'a\'b`, []CbatchArg{{"-J", `a\b`}}},
		{"trailing literal backslash", `#CBATCH --output result\`, []CbatchArg{{"--output", `result\`}}},
		{"multiple quoted options", `#CBATCH -J 'two words' --output="result file.out" --comment=pre"two words"post`, []CbatchArg{{"-J", "two words"}, {"--output", "result file.out"}, {"--comment", "pretwo wordspost"}}},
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
		{"missing gpus before option", "#CBATCH --gpus-per-node --hold", "--gpus-per-node requires an argument"},
		{"unclosed quote", `#CBATCH -J "unfinished`, "unmatched"},
		{"unclosed JSON", `#CBATCH --extra-attr {"key": "value"`, "invalid JSON"},
		{"invalid JSON", `#CBATCH --extra-attr {"key": }`, "invalid JSON"},
		{"JSON trailing characters", `#CBATCH --extra-attr {"key":"value"}oops`, "expected whitespace after JSON"},
		{"JSON adjacent option", `#CBATCH --extra-attr={"key":"value"}--hold`, "expected whitespace after JSON"},
		{"unknown option", "#CBATCH --no-such-option=value", "unrecognized directive"},
		{"unexpected word", "#CBATCH stray", "invalid directive"},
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

func TestCLineProcessorCompatibleErrors(t *testing.T) {
	for _, tc := range []struct {
		line, want string
	}{
		{"#SBATCH --output", "--output requires an argument"},
		{"#SBATCH -N", "-N requires an argument"},
		{"#SBATCH --hold -o", "-o requires an argument"},
		{"#SBATCH --output # comment", "--output requires an argument"},
		{"#SBATCH --gres --hold", "--gres requires an argument"},
		{"#SBATCH --gpus-per-node --hold", "--gpus-per-node requires an argument"},
		{"#SBATCH --no-such-option=value", "unrecognized directive"},
		{"#SBATCH -?value", "unrecognized directive"},
		{"#SBATCH stray", "invalid directive"},
		{"#SBATCH -N2 stray", "invalid directive"},
		{`#SBATCH -J "unfinished`, "Unmatched"},
	} {
		t.Run(tc.line, func(t *testing.T) {
			var args []CbatchArg
			var shell []string
			err := (&cLineProcessor{}).Process(tc.line, &shell, &args)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error = %v, want %q", err, tc.want)
			}
		})
	}
}

func TestCLineProcessorCompatibleLexing(t *testing.T) {
	for _, tc := range []struct {
		line string
		want []CbatchArg
	}{
		{`#SBATCH --output job#1.out --hold`, []CbatchArg{{"--output", "job#1.out"}, {"--hold", "true"}}},
		{`#SBATCH --output job.out # comment --hold`, []CbatchArg{{"--output", "job.out"}}},
		{`#SBATCH --gres gpu --hold`, []CbatchArg{{"--gres", "gpu"}, {"--hold", "true"}}},
		{`#SBATCH --output 'job#1.out' -J "two words"`, []CbatchArg{{"--output", "job#1.out"}, {"-J", "two words"}}},
		{`#SBATCH --output C:\work\result.out`, []CbatchArg{{"--output", "C:workresult.out"}}},
		{`#SBATCH --extra-attr '{"key":"value"}'`, []CbatchArg{{"--extra-attr", `{"key":"value"}`}}},
		{`#SBATCH`, nil},
		{`#SBATCH # comment`, nil},
		{`#SBATCH -N2 -Jname -o-output`, []CbatchArg{{"-N", "2"}, {"-J", "name"}, {"-o", "-output"}}},
		{`#SBATCH -N 2 -J name -o output`, []CbatchArg{{"-N", "2"}, {"-J", "name"}, {"-o", "output"}}},
		{`#SBATCH -N=2 -J="two words" --output=-result.log`, []CbatchArg{{"-N", "2"}, {"-J", "two words"}, {"--output", "-result.log"}}},
		{`#SBATCH --output "-result.log" -J -foo`, []CbatchArg{{"--output", "-result.log"}, {"-J", "-foo"}}},
		{`#SBATCH --output --hold`, []CbatchArg{{"--output", "--hold"}}},
		{`#SBATCH -N-2 -c -1 --nodes=-3`, []CbatchArg{{"-N", "-2"}, {"-c", "-1"}, {"--nodes", "-3"}}},
		{`#SBATCH --output= -J "" -o=`, []CbatchArg{{"--output", ""}, {"-J", ""}, {"-o", ""}}},
		{`#SBATCH --exclusive -H --get-user-env --pod-userns`, []CbatchArg{{"--exclusive", "true"}, {"-H", "true"}, {"--get-user-env", "true"}, {"--pod-userns", "true"}}},
		{`#SBATCH --exclusive=false -H=false --get-user-env false --pod-userns=true`, []CbatchArg{{"--exclusive", "false"}, {"-H", "false"}, {"--get-user-env", "false"}, {"--pod-userns", "true"}}},
		{`#SBATCH -Hfalse --hold false`, []CbatchArg{{"-H", "false"}, {"--hold", "false"}}},
		{`#SBATCH --exclusive= --hold`, []CbatchArg{{"--exclusive", ""}, {"--hold", "true"}}},
		{`#SBATCH --extra-attr {"key":"value"}`, []CbatchArg{{"--extra-attr", `{key:value}`}}},
	} {
		t.Run(tc.line, func(t *testing.T) {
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
