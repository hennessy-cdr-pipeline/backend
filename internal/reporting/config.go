package reporting

import (
	"errors"
	"flag"
	"os"
)

// Config holds the HTTP and PostgreSQL settings for Reporting.
type Config struct {
	ListenAddr  string
	DatabaseURL string
}

// ParseConfig reads environment settings and lets -listen override the HTTP address.
func ParseConfig(flags *flag.FlagSet, args []string) (Config, error) {
	cfg := Config{DatabaseURL: os.Getenv("CDR_DATABASE_URL")}
	flags.StringVar(&cfg.ListenAddr, "listen", os.Getenv("CDR_REPORTING_LISTEN"), "адрес HTTP-сервера Reporting (host:port)")
	if err := flags.Parse(args); err != nil {
		return Config{}, err
	}
	return cfg, cfg.Validate()
}

func (cfg Config) Validate() error {
	if cfg.ListenAddr == "" {
		return errors.New("CDR_REPORTING_LISTEN or -listen is required")
	}
	if cfg.DatabaseURL == "" {
		return errors.New("CDR_DATABASE_URL is required")
	}
	return nil
}
