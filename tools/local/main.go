// Local manages the deployments on this computer: one kind cluster, shared by
// every plan, and one namespace in it for each plan. Run it from the main folder
// of the project, through make cluster-up, local-up, local-down and cluster-down.
//
// It uses its own kubeconfig file, never the one of the user.
package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
)

const (
	cluster     = "realtime-observability"
	services    = "services" // the namespace of what every plan shares
	stateDir    = ".local"   // ignored by git
	placeholder = "plan-000" // the name of the plan in the files
)

// serviceNames are the deployments that cluster-up waits for.
var serviceNames = []string{"pulsar", "prometheus"}

// local is one copy of the project, working on one plan.
type local struct{ root, plan string }

func main() {
	plan := flag.String("plan", "", "the plan to deploy, such as plan-003")
	flag.Parse()
	root, err := os.Getwd()
	l := local{root, *plan}
	commands := map[string]func() error{"cluster-up": l.clusterUp, "cluster-down": l.clusterDown, "up": l.up, "down": l.down}
	command := commands[flag.Arg(0)]
	if command == nil || flag.NArg() != 1 {
		fmt.Fprintln(os.Stderr, "usage: local cluster-up|cluster-down, or local -plan=NAME up|down")
		os.Exit(2)
	}
	if err == nil && !strings.HasPrefix(flag.Arg(0), "cluster-") {
		err = checkPlan(*plan)
	}
	if err == nil {
		err = command()
	}
	if err != nil {
		fmt.Fprintf(os.Stderr, "\nFAILED: %v\n", err)
		os.Exit(1)
	}
}

// checkPlan also makes sure that no other namespace can be changed or removed.
func checkPlan(plan string) error {
	if !regexp.MustCompile(`^plan-[a-z0-9]([a-z0-9-]{0,40}[a-z0-9])?$`).MatchString(plan) || plan == placeholder {
		return fmt.Errorf("%q is not the name of a plan: use a branch such as plan/003-example, or PLAN=plan-003", plan)
	}
	return nil
}

func (l local) clusterUp() error {
	exists, err := l.connect()
	if err != nil {
		return err
	}
	wait := append([]string{"wait", "--for=condition=Available", "--timeout=1s", "deployment"}, serviceNames...)
	if exists && l.kubectl(services, wait...).Run() == nil {
		fmt.Println("the cluster is already running")
		return nil
	}
	folder, err := l.copyFiles("services")
	if err != nil {
		return err
	}
	if !exists {
		create := l.kind("create", "cluster", "--config", filepath.Join(l.root, "deploy/overlays/local/kind.yaml"),
			"--kubeconfig", l.kubeconfig(), "--wait", "2m")
		if err := show(create); err != nil {
			return err
		}
	}
	// The certificates stay the same while the cluster exists, because the
	// programs of every plan use them.
	certificates := filepath.Join(folder, "certificates")
	err = errors.Join(l.readSecret("pulsar-certificates", filepath.Join(certificates, "server")),
		l.readSecret("client-certificates", filepath.Join(certificates, "client")))
	if errors.Is(err, fs.ErrNotExist) {
		err = createCertificates(certificates)
	}
	if err != nil {
		return err
	}
	if err := show(l.kubectl(services, "apply", "-k", folder)); err != nil {
		return err
	}
	return l.waitFor(services, serviceNames)
}

func (l local) clusterDown() error {
	if err := show(l.kind("delete", "cluster", "--kubeconfig", l.kubeconfig())); err != nil {
		return err
	}
	return os.RemoveAll(filepath.Join(l.root, stateDir))
}

// up can run again, to apply changes.
func (l local) up() error {
	if err := l.mustConnect(); err != nil {
		return err
	}
	folder, err := l.copyFiles("programs")
	if err != nil {
		return err
	}
	programs, err := l.programs()
	if err != nil {
		return err
	}
	client := filepath.Join(l.root, stateDir, "client")
	if err := l.readSecret("client-certificates", client); err != nil {
		return err
	}
	var topics, running []string
	for _, program := range programs {
		if err := copySecret(client, filepath.Join(folder, program, "certificates")); err != nil {
			return err
		}
		content, err := os.ReadFile(filepath.Join(folder, program, "topics.txt"))
		if err != nil {
			return err
		}
		topics = append(topics, strings.Fields(string(content))...)
		if err := show(l.kind("load", "docker-image", "realtime-observability/"+program+":"+l.plan)); err != nil {
			return err
		}
		if l.kubectl(l.plan, "get", "deployment", program).Run() == nil {
			running = append(running, "deployment/"+program)
		}
	}
	if err := l.createTopics(topics); err != nil {
		return err
	}
	if err := l.applyPrograms(); err != nil {
		return err
	}
	if len(running) > 0 {
		// The image can be new with the same name, which Kubernetes does not notice.
		if err := show(l.kubectl(l.plan, append([]string{"rollout", "restart"}, running...)...)); err != nil {
			return err
		}
	}
	if err := l.waitFor(l.plan, programs); err != nil {
		return err
	}
	fmt.Printf("\nREADY: %s\n", strings.Join(programs, ", "))
	fmt.Println("  Prometheus  http://localhost:29090")
	fmt.Println("  Pulsar      pulsar+ssl://localhost:26651, with the certificates in .local/client")
	fmt.Printf("  kubectl     kubectl --kubeconfig .local/kubeconfig -n %s get pods\n", l.plan)
	return nil
}

// down removes what up created, and nothing of other plans.
func (l local) down() error {
	exists, err := l.connect()
	if err != nil {
		return err
	}
	if exists {
		if err := show(l.kubectl(l.plan, "delete", "namespace", l.plan, "--ignore-not-found", "--timeout=2m")); err != nil {
			return err
		}
		// 404 means that it was removed before.
		if err := l.pulsarAdmin("DELETE namespaces/example/"+l.plan+"?force=true", "204 404"); err != nil {
			return err
		}
	}
	return os.RemoveAll(filepath.Join(l.root, stateDir))
}

// copyFiles copies the deploy folder, with the name of the plan in it, and
// returns the folder of one part of the local overlay. Nothing confidential or
// generated is therefore ever next to files that are in git.
func (l local) copyFiles(part string) (string, error) {
	// Private from the start, because certificates are added to the copy.
	if err := writeSecret(filepath.Join(l.root, stateDir), nil); err != nil {
		return "", err
	}
	target := filepath.Join(l.root, stateDir, "deploy")
	if err := os.RemoveAll(target); err != nil {
		return "", err
	}
	if err := os.CopyFS(target, os.DirFS(filepath.Join(l.root, "deploy"))); err != nil {
		return "", err
	}
	if l.plan != "" {
		err := filepath.WalkDir(target, func(name string, entry fs.DirEntry, err error) error {
			if err != nil || entry.IsDir() {
				return err
			}
			content, err := os.ReadFile(name)
			if err != nil {
				return err
			}
			return os.WriteFile(name, bytes.ReplaceAll(content, []byte(placeholder), []byte(l.plan)), 0o600)
		})
		if err != nil {
			return "", err
		}
	}
	return l.folder(part), nil
}

func (l local) folder(part string) string {
	return filepath.Join(l.root, stateDir, "deploy/overlays/local", part)
}

// programs returns the programs of the local overlay: one folder each.
func (l local) programs() ([]string, error) {
	files, err := filepath.Glob(filepath.Join(l.folder("programs"), "*", "kustomization.yaml"))
	if err == nil && len(files) == 0 {
		err = errors.New("there are no programs in deploy/overlays/local/programs")
	}
	var names []string
	for _, file := range files {
		names = append(names, filepath.Base(filepath.Dir(file)))
	}
	return names, err
}

func (l local) applyPrograms() error {
	return show(l.kubectl(l.plan, "apply", "-k", l.folder("programs")))
}

// connect tells if the cluster exists, and writes the kubeconfig file for it.
func (l local) connect() (bool, error) {
	output, err := exec.Command("kind", "get", "clusters", "--quiet").Output()
	if err != nil {
		return false, fmt.Errorf("list the kind clusters: %w (is everything installed? run make tools-check)", err)
	}
	if !slices.Contains(strings.Fields(string(output)), cluster) {
		return false, nil
	}
	config, err := l.kind("get", "kubeconfig").Output()
	if err != nil {
		return false, fmt.Errorf("get the kubeconfig: %w", err)
	}
	return true, writeSecret(filepath.Join(l.root, stateDir), map[string][]byte{"kubeconfig": config})
}

func (l local) mustConnect() error {
	exists, err := l.connect()
	if err == nil && !exists {
		err = errors.New("the cluster is not running: run make cluster-up")
	}
	return err
}

// readSecret writes a Secret of the services to a folder. The error is
// fs.ErrNotExist if the cluster does not have it.
func (l local) readSecret(name, dir string) error {
	output, err := l.kubectl(services, "get", "secret", name, "--ignore-not-found", "--output=json").Output()
	if err != nil {
		return fmt.Errorf("read the secret %s: %w", name, err)
	}
	if len(output) == 0 {
		return fmt.Errorf("the secret %s: %w", name, fs.ErrNotExist)
	}
	var secret struct{ Data map[string][]byte }
	if err := json.Unmarshal(output, &secret); err != nil {
		return err
	}
	return writeSecret(dir, secret.Data)
}

// createTopics creates them in Pulsar, or keeps them if they exist.
func (l local) createTopics(topics []string) error {
	requests := []string{
		`PUT tenants/example {"allowedClusters":["standalone"]}`,
		"PUT namespaces/example/" + l.plan + " {}",
	}
	for _, topic := range topics {
		requests = append(requests, "PUT "+strings.Replace(topic, "://", "/", 1)+" {}")
	}
	for _, request := range requests {
		if err := l.pulsarAdmin(request, "204 409"); err != nil {
			return err
		}
	}
	return nil
}

// pulsarAdmin sends "METHOD path body" to the admin API of Pulsar, which only
// answers inside its own container.
func (l local) pulsarAdmin(request, accepted string) error {
	parts := append(strings.SplitN(request, " ", 3), "")
	output, err := l.kubectl(services, "exec", "deployment/pulsar", "--", "curl", "-sS", "-w", "\n%{http_code}",
		"-X", parts[0], "-H", "Content-Type: application/json", "-d", parts[2],
		"http://127.0.0.1:8080/admin/v2/"+parts[1]).CombinedOutput()
	text := strings.TrimSpace(string(output))
	if err != nil {
		return fmt.Errorf("ask Pulsar to %s: %w: %s", request, err, text)
	}
	if !strings.Contains(accepted, text[len(text)-3:]) {
		return fmt.Errorf("Pulsar refused to %s: %s", request, text)
	}
	return nil
}

func (l local) kubeconfig() string { return filepath.Join(l.root, stateDir, "kubeconfig") }

// kind returns a command that works only on the cluster of this project.
func (l local) kind(args ...string) *exec.Cmd {
	return exec.Command("kind", append(args, "--name", cluster)...)
}

// kubectl returns a command that works only on the cluster of this project.
func (l local) kubectl(namespace string, args ...string) *exec.Cmd {
	return exec.Command("kubectl", append([]string{"--kubeconfig", l.kubeconfig(),
		"--context", "kind-" + cluster, "--namespace", namespace}, args...)...)
}

// waitFor waits until the deployments run their newest version.
func (l local) waitFor(namespace string, deployments []string) error {
	for _, deployment := range deployments {
		if err := show(l.kubectl(namespace, "rollout", "status", "deployment/"+deployment, "--timeout=5m")); err != nil {
			show(l.kubectl(namespace, "get", "pods"))
			show(l.kubectl(namespace, "logs", "deployment/"+deployment, "--tail=20"))
			return fmt.Errorf("%s did not start, see its last logs above: %w", deployment, err)
		}
	}
	return nil
}

// show runs a command and prints its output.
func show(cmd *exec.Cmd) error {
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("%s: %w", strings.Join(cmd.Args, " "), err)
	}
	return nil
}
