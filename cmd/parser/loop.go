package main

import (
	"fmt"
	"net"
	"regexp"
	"slices"
	"strings"
)

// checkNoLoop returns an error if the parser would read its own output, possibly
// forever: when it writes to a source topic, on the same Pulsar.
func checkNoLoop(s *settings) error {
	if !sameAddress(s.source.PulsarURL, s.dest.PulsarURL) {
		return nil
	}
	for _, target := range []struct{ setting, topic string }{{"DEST_TOPIC", s.destTopic}, {"ERROR_TOPIC", s.errorTopic}} {
		for _, source := range s.sourceTopics {
			if sameTopic(target.topic, source) {
				return fmt.Errorf("%s %q is the same topic as %q in SOURCE_TOPICS, on the same Pulsar: "+
					"the parser would read its own output", target.setting, target.topic, source)
			}
		}
	}
	return nil
}

var partition = regexp.MustCompile(`-partition-(0|[1-9][0-9]*)$`)

// sameTopic compares full topic names. A partition is part of its topic, but two
// different partitions of a topic are not the same.
func sameTopic(a, b string) bool {
	return a == b || partition.ReplaceAllString(a, "") == b || a == partition.ReplaceAllString(b, "")
}

// sameAddress tells whether two Pulsar addresses have a server in common. An
// address can list several, as in pulsar+ssl://host-a:6651,host-b:6651.
func sameAddress(a, b string) bool {
	other := servers(b)
	return slices.ContainsFunc(servers(a), func(server string) bool { return slices.Contains(other, server) })
}

func servers(url string) []string {
	scheme, hosts, _ := strings.Cut(strings.ToLower(url), "://")
	hosts, _, _ = strings.Cut(hosts, "/")
	port := "6650"
	if scheme == "pulsar+ssl" {
		port = "6651"
	}
	servers := strings.FieldsFunc(hosts, func(r rune) bool { return r == ',' || r == ';' })
	for i, server := range servers {
		if _, _, err := net.SplitHostPort(server); err != nil { // without a port
			servers[i] = net.JoinHostPort(strings.Trim(server, "[]"), port)
		}
	}
	return servers
}
