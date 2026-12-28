package takt

import "log/slog"

func (Config) String() string                 { return "takt.Config([redacted])" }
func (Config) GoString() string               { return "takt.Config([redacted])" }
func (Client) String() string                 { return "takt.Client([redacted])" }
func (Client) GoString() string               { return "takt.Client([redacted])" }
func (Worker) String() string                 { return "takt.Worker([redacted])" }
func (Worker) GoString() string               { return "takt.Worker([redacted])" }
func (GovernorClient) String() string         { return "takt.GovernorClient([redacted])" }
func (GovernorClient) GoString() string       { return "takt.GovernorClient([redacted])" }
func (Grant) String() string                  { return "takt.Grant([redacted])" }
func (Grant) GoString() string                { return "takt.Grant([redacted])" }
func (Invocation) String() string             { return "takt.Invocation([redacted])" }
func (Invocation) GoString() string           { return "takt.Invocation([redacted])" }
func (Monitor) String() string                { return "takt.Monitor([redacted])" }
func (Monitor) GoString() string              { return "takt.Monitor([redacted])" }
func (Job) String() string                    { return "takt.Job([redacted])" }
func (Job) GoString() string                  { return "takt.Job([redacted])" }
func (Policy) String() string                 { return "takt.Policy([redacted])" }
func (Policy) GoString() string               { return "takt.Policy([redacted])" }
func (Outcome) String() string                { return "takt.Outcome([redacted])" }
func (Outcome) GoString() string              { return "takt.Outcome([redacted])" }
func (v Config) LogValue() slog.Value         { return slog.StringValue(v.String()) }
func (v Client) LogValue() slog.Value         { return slog.StringValue(v.String()) }
func (v Worker) LogValue() slog.Value         { return slog.StringValue(v.String()) }
func (v GovernorClient) LogValue() slog.Value { return slog.StringValue(v.String()) }
func (v Grant) LogValue() slog.Value          { return slog.StringValue(v.String()) }
func (v Invocation) LogValue() slog.Value     { return slog.StringValue(v.String()) }
func (v Monitor) LogValue() slog.Value        { return slog.StringValue(v.String()) }
func (v Job) LogValue() slog.Value            { return slog.StringValue(v.String()) }
func (v Policy) LogValue() slog.Value         { return slog.StringValue(v.String()) }
func (v Outcome) LogValue() slog.Value        { return slog.StringValue(v.String()) }
