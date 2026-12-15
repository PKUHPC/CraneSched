/**
 * Copyright (c) 2024 Peking University and Peking University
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

package main

import (
	"bytes"
	"fmt"
	"os"
	"os/exec"
	"strings"

	"github.com/PKUHPC/CraneSched/go/api"
	"github.com/PKUHPC/CraneSched/go/generated/protos"
	"github.com/PKUHPC/CraneSched/go/internal/util"
	log "github.com/sirupsen/logrus"
	"github.com/tidwall/gjson"
	"gopkg.in/yaml.v3"
)

var _ api.Plugin = &MailPlugin{}
var _ api.JobLifecycleHooks = &MailPlugin{}

var PluginInstance = MailPlugin{}

// Plugin internal config
type config struct {
	SenderAddr  string `yaml:"SenderAddr"`
	SubjectOnly bool   `yaml:"SubjectOnly"`
}

type MailPlugin struct {
	config
	runMail func(args []string, body string) error
}

func (p *MailPlugin) parseExtraAttrInJob(t *protos.JobInfo) (mailtype string, mailuser string, err error) {
	if t.ExtraAttr != "" && !gjson.Valid(t.ExtraAttr) {
		return "", "", fmt.Errorf("invalid JSON string")
	}

	if mt := gjson.Get(t.ExtraAttr, "mail.type"); mt.Exists() {
		if mt.Type != gjson.String {
			return "", "", fmt.Errorf("invalid mail.type")
		}
		mailtype = mt.String()
	}
	if mu := gjson.Get(t.ExtraAttr, "mail.user"); mu.Exists() {
		if mu.Type != gjson.String {
			return "", "", fmt.Errorf("invalid mail.user")
		}
		mailuser = mu.String()
	}

	return mailtype, mailuser, nil
}

func (p *MailPlugin) subject(t *protos.JobInfo, mailtype string) string {
	subject := fmt.Sprintf("[CraneSched] JobID=%v, Name=%v, MailType=%v, Status=%v",
		t.JobId, t.Name, mailtype, t.Status.String())

	if t.Status != protos.JobStatus_Running {
		subject += fmt.Sprintf(", ElapsedTime=%v, ExitCode=%v", t.ElapsedTime.AsDuration(), t.ExitCode)
	}
	return subject
}

func (p *MailPlugin) body(t *protos.JobInfo) string {
	body := fmt.Sprintf(
		"Job ID: %v\nJob Name: %v\nState: %v\nWorking Dir: %v\nStart Time: %v\n",
		t.JobId, sanitizeSingleLine(t.Name), t.Status.String(), sanitizeSingleLine(t.Cwd), t.StartTime.AsTime().Local())

	if t.Status != protos.JobStatus_Running {
		body += fmt.Sprintf("End Time: %v\nElapsed Time: %v\nExit Code: %v\n",
			t.EndTime.AsTime().Local(), t.ElapsedTime.AsDuration(), t.ExitCode)
	}

	body += fmt.Sprintf("Node Number: %d\nNodes List: %s\n",
		t.NodeNum, sanitizeSingleLine(t.GetCranedList()))

	body += "\nThis mail is automatically sent by CraneSched. Please do not reply.\n"

	return body
}

func parseMailTypes(raw string) map[string]bool {
	events := make(map[string]bool)
	for part := range strings.SplitSeq(raw, ",") {
		tok := strings.ToUpper(strings.TrimSpace(part))
		if tok == "" {
			continue
		}
		switch tok {
		case "NONE":
			return nil
		case "TIME_LIMIT", "TIME_LIMIT_90", "TIME_LIMIT_80", "TIME_LIMIT_50":
			events["TIMELIMIT"] = true
		default:
			events[tok] = true
		}
	}
	return events
}

func resolveRecipient(job *protos.JobInfo, mailuser string) string {
	if mailuser != "" {
		return mailuser
	}
	return job.GetUsername()
}

func sanitizeSingleLine(s string) string {
	return strings.Map(func(r rune) rune {
		if r < 0x20 || r == 0x7f {
			return ' '
		}
		return r
	}, s)
}

func (p *MailPlugin) send(subject, body, to, cc, bcc string) error {
	recipients, err := util.ParseMailUser(to)
	if err != nil {
		return fmt.Errorf("invalid mail recipient: %w", err)
	}
	var ccAddrs []string
	if cc != "" {
		ccAddrs, err = util.ParseMailUser(cc)
		if err != nil {
			return fmt.Errorf("invalid cc recipient: %w", err)
		}
	}
	var bccAddrs []string
	if bcc != "" {
		bccAddrs, err = util.ParseMailUser(bcc)
		if err != nil {
			return fmt.Errorf("invalid bcc recipient: %w", err)
		}
	}

	args := make([]string, 0, 8+len(recipients)+2*len(ccAddrs)+2*len(bccAddrs))
	if p.SenderAddr != "" {
		senderAddrs, err := util.ParseMailUser(p.SenderAddr)
		if err != nil || len(senderAddrs) != 1 {
			return fmt.Errorf("invalid SenderAddr")
		}
		args = append(args, "-r", senderAddrs[0])
	}
	args = append(args, "-s", sanitizeSingleLine(subject))
	for _, addr := range ccAddrs {
		args = append(args, "-c", addr)
	}
	for _, addr := range bccAddrs {
		args = append(args, "-b", addr)
	}
	args = append(args, recipients...)

	log.Tracef("Executing mail with args: %q", args)
	if p.runMail != nil {
		return p.runMail(args, body)
	}

	cmd := exec.Command("mail", args...)
	cmd.Stdin = bytes.NewBufferString(body)
	if out, err := cmd.CombinedOutput(); err != nil {
		if msg := strings.TrimSpace(string(out)); msg != "" {
			return fmt.Errorf("%w: %s", err, msg)
		}
		return err
	}
	return nil
}

func (p *MailPlugin) Name() string {
	return "Mail"
}

func (p *MailPlugin) Version() string {
	return "v0.0.1"
}

func (p *MailPlugin) Load(meta api.PluginMeta) error {
	if meta.Config == "" {
		return fmt.Errorf("no config file specified")
	}

	content, err := os.ReadFile(meta.Config)
	if err != nil {
		return err
	}

	var cfg config
	if err := yaml.Unmarshal(content, &cfg); err != nil {
		return err
	}
	if cfg.SenderAddr != "" {
		senderAddrs, err := util.ParseMailUser(cfg.SenderAddr)
		if err != nil || len(senderAddrs) != 1 {
			return fmt.Errorf("invalid SenderAddr")
		}
	}
	p.config = cfg

	log.Infoln("Mail plugin is initialized.")
	log.Tracef("Mail plugin config: %v", p.config)

	return nil
}

func (p *MailPlugin) Unload(meta api.PluginMeta) error {
	log.Infoln("Mail plugin is unloaded.")
	return nil
}

func (p *MailPlugin) StartHook(ctx *api.PluginContext) {
	req, ok := ctx.Request().(*protos.StartHookRequest)
	if !ok {
		log.Errorln("Invalid request type, expected StartHookRequest.")
		return
	}

	for _, job := range req.GetJobInfoList() {
		mailtype, mailuser, err := p.parseExtraAttrInJob(job)
		if err != nil {
			log.Tracef("Failed to parse extra attributes: %v", err)
			continue
		}

		events := parseMailTypes(mailtype)
		if !events["ALL"] && !events["BEGIN"] {
			continue
		}

		to := resolveRecipient(job, mailuser)
		if to == "" {
			log.Tracef("Mail recipient not available in job %v", job.JobId)
			continue
		}

		subject := p.subject(job, mailtype)
		body := ""
		if !p.SubjectOnly {
			body = p.body(job)
		}

		if err := p.send(subject, body, to, "", ""); err != nil {
			log.Warnf("Failed to send mail: %v", err)
		}
	}
}

func (p *MailPlugin) EndHook(ctx *api.PluginContext) {
	req, ok := ctx.Request().(*protos.EndHookRequest)
	if !ok {
		log.Errorln("Invalid request type, expected EndHookRequest.")
		return
	}

	for _, job := range req.GetJobInfoList() {
		mailtype, mailuser, err := p.parseExtraAttrInJob(job)
		if err != nil {
			log.Tracef("Failed to parse extra attributes: %v", err)
			continue
		}

		events := parseMailTypes(mailtype)
		if len(events) == 0 {
			continue
		}

		shouldSend := events["ALL"] ||
			events["END"] ||
			(events["FAIL"] && job.Status == protos.JobStatus_Failed) ||
			(events["TIMELIMIT"] && job.Status == protos.JobStatus_ExceedTimeLimit) ||
			(events["OOM"] && job.Status == protos.JobStatus_OutOfMemory)
		if !shouldSend {
			continue
		}

		to := resolveRecipient(job, mailuser)
		if to == "" {
			log.Tracef("Mail recipient not available in job %v", job.JobId)
			continue
		}

		subject := p.subject(job, mailtype)
		body := ""
		if !p.SubjectOnly {
			body = p.body(job)
		}

		if err := p.send(subject, body, to, "", ""); err != nil {
			log.Warnf("Failed to send mail: %v", err)
		}
	}
}
