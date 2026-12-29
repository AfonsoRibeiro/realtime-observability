package config

// Connection holds the settings of one Pulsar connection.
type Connection struct {
	// Name is the prefix of the settings, such as "source" or "dest".
	Name string

	PulsarURL     string
	TLSCertFile   string
	TLSKeyFile    string
	TLSCAFile     string
	AllowInsecure bool
}

// Usual connection names, giving the SOURCE_ and DEST_ variables.
const (
	Source = "source"
	Dest   = "dest"
)

// Connection registers the settings of a Pulsar connection. The pulsarx package
// checks them when it connects.
func (s *Set) Connection(name string) *Connection {
	c := &Connection{Name: name}
	text := func(target *string, suffix, usage string, opts ...Option) {
		s.Var(name+suffix, "", usage, func(raw string) error {
			*target = raw
			return nil
		}, opts...)
	}
	text(&c.PulsarURL, "-pulsar-url", "Pulsar address, such as pulsar+ssl://host:6651", Required())
	text(&c.TLSCertFile, "-tls-cert-file", "client certificate file, in PEM format")
	text(&c.TLSKeyFile, "-tls-key-file", "client private key file, in PEM format")
	text(&c.TLSCAFile, "-tls-ca-file", "file with the trusted CA certificates, in PEM format")
	s.boolVar(&c.AllowInsecure, name+"-allow-insecure",
		"accept unencrypted addresses and unverified certificates, for local use only")
	return c
}
