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
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"sync"
	"time"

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

const (
	defaultMailTimeout   = 15 * time.Second
	defaultMailWaitDelay = 2 * time.Second
	maxMailOutputBytes   = 4096
)

type MailPlugin struct {
	config
}

type limitedBuffer struct {
	mu        sync.Mutex
	buf       bytes.Buffer
	limit     int
	truncated bool
}

func (b *limitedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	origLen := len(p)
	if b.limit <= 0 {
		return origLen, nil
	}
	remaining := b.limit - b.buf.Len()
	if remaining <= 0 {
		b.truncated = true
		return origLen, nil
	}
	if len(p) > remaining {
		p = p[:remaining]
		b.truncated = true
	}
	_, _ = b.buf.Write(p)
	return origLen, nil
}

func (b *limitedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	s := strings.TrimSpace(b.buf.String())
	if b.truncated {
		if s == "" {
			return "...(truncated)"
		}
		return s + "...(truncated)"
	}
	return s
}

func (p *MailPlugin) parseExtraAttrInJob(t *protos.JobInfo) (mailtype string, mailuser string, err error) {
	extra := t.ExtraAttr
	if extra != "" {
		normalized, ok := util.NormalizeJSONObject(extra)
		if !ok {
			return "", "", fmt.Errorf("invalid JSON string")
		}
		extra = normalized
	}

	if mt := gjson.Get(extra, "mail.type"); mt.Exists() {
		if mt.Type != gjson.String {
			return "", "", fmt.Errorf("invalid mail.type")
		}
		mailtype = mt.String()
	}
	if mu := gjson.Get(extra, "mail.user"); mu.Exists() {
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
	normalized, _, err := util.ParseSlurmMailType(raw)
	if err != nil || normalized == "NONE" {
		return nil
	}
	events := make(map[string]bool)
	for tok := range strings.SplitSeq(normalized, ",") {
		events[tok] = true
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
		if r < 0x20 || r == 0x7f || r == '\u0085' || r == '\u2028' || r == '\u2029' {
			return ' '
		}
		return r
	}, s)
}

func (p *MailPlugin) send(subject, body, to string) error {
	return p.sendWithLimits(subject, body, to, defaultMailTimeout, defaultMailWaitDelay)
}

func (p *MailPlugin) sendWithLimits(subject, body, to string, timeout, waitDelay time.Duration) error {
	recipients, err := util.ParseMailUser(to)
	if err != nil {
		return fmt.Errorf("invalid mail recipient: %w", err)
	}

	args := make([]string, 0, 4+len(recipients))
	if p.SenderAddr != "" {
		senderAddrs, err := util.ParseMailUser(p.SenderAddr)
		if err != nil || len(senderAddrs) != 1 {
			return fmt.Errorf("invalid SenderAddr")
		}
		args = append(args, "-r", senderAddrs[0])
	}
	args = append(args, "-s", sanitizeSingleLine(subject))
	args = append(args, recipients...)

	log.Tracef("Executing mail with args: %q", args)
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	cmd := exec.CommandContext(ctx, "mail", args...)
	cmd.WaitDelay = waitDelay
	cmd.Stdin = bytes.NewBufferString(body)
	out := limitedBuffer{limit: maxMailOutputBytes}
	cmd.Stdout = &out
	cmd.Stderr = &out
	if err := cmd.Run(); err != nil {
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			if msg := out.String(); msg != "" {
				return fmt.Errorf("mail command timed out after %s: %w: %s", timeout, ctx.Err(), msg)
			}
			return fmt.Errorf("mail command timed out after %s: %w", timeout, ctx.Err())
		}
		if msg := out.String(); msg != "" {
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

func (p *MailPlugin) notifyJobs(jobs []*protos.JobInfo, match func(*protos.JobInfo, map[string]bool) bool) {
	for _, job := range jobs {
		mailtype, mailuser, err := p.parseExtraAttrInJob(job)
		if err != nil {
			log.Tracef("Failed to parse extra attributes: %v", err)
			continue
		}

		events := parseMailTypes(mailtype)
		if len(events) == 0 || !match(job, events) {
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

		if err := p.send(subject, body, to); err != nil {
			log.Warnf("Failed to send mail: %v", err)
		}
	}
}

func (p *MailPlugin) StartHook(ctx *api.PluginContext) {
	req, ok := ctx.Request().(*protos.StartHookRequest)
	if !ok {
		log.Errorln("Invalid request type, expected StartHookRequest.")
		return
	}

	p.notifyJobs(req.GetJobInfoList(), func(_ *protos.JobInfo, events map[string]bool) bool {
		return events["ALL"] || events["BEGIN"]
	})
}

func (p *MailPlugin) EndHook(ctx *api.PluginContext) {
	req, ok := ctx.Request().(*protos.EndHookRequest)
	if !ok {
		log.Errorln("Invalid request type, expected EndHookRequest.")
		return
	}

	p.notifyJobs(req.GetJobInfoList(), func(job *protos.JobInfo, events map[string]bool) bool {
		return events["ALL"] ||
			events["END"] ||
			(events["FAIL"] && job.Status == protos.JobStatus_Failed) ||
			(events["TIMELIMIT"] && job.Status == protos.JobStatus_ExceedTimeLimit) ||
			(events["OOM"] && job.Status == protos.JobStatus_OutOfMemory)
	})
}
