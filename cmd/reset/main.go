// Command reset returns the trading system to a virgin state so a test
// run can start from zero. Two kinds of state must go TOGETHER:
//
//  1. The durable RabbitMQ queues — anything still buffered there
//     (intents from a slow consumer, fills waiting for a restart) would
//     be delivered into freshly-emptied inboxes and resurrect half the
//     old state. A naive `rm -rf data/` alone leaves exactly this trap.
//  2. The SQLite files — data/position.db and data/risk.db plus their
//     -wal/-shm sidecars: the services' inboxes, ledgers, reservations.
//
// Order matters: queues are purged FIRST, then the databases are
// deleted. If the broker is unreachable the run aborts before any local
// state is destroyed — a half reset (empty DBs + stale buffered
// messages) is the one state this tool exists to prevent.
//
// Usage:
//
//	go run ./cmd/reset              # full reset: purge queues, delete DBs
//	go run ./cmd/reset --dry-run    # show the plan and live queue depths, change nothing
//	go run ./cmd/reset --db-only    # delete DBs only — RARELY what you want
//	go run ./cmd/reset --queues-only
//	go run ./cmd/reset --recreate   # DELETE queues instead of purging (topology changes)
//
// Stop the services before resetting (reset_script.sh does it for you):
// a running service keeps writing to a deleted SQLite file through its
// still-open file handle, and its unacked messages survive a purge.
package main

import (
	"errors"
	"flag"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"

	amqp "github.com/rabbitmq/amqp091-go"

	"trading-system/constants"
	"trading-system/internal/messaging"
)

// Every queue the topology owns. Exchanges hold no messages, so they
// need no resetting — setup re-declares them idempotently anyway.
var queues = []string{
	constants.QueueStrategyMarketData,
	constants.QueueRiskIntents,
	constants.QueueExecutionOrders,
	constants.QueueRiskOrderLifecycle,
	constants.QueuePositionFills,
	constants.QueueExecutionDeadLetters,
}

var dbFiles = []string{
	constants.DBPathPosition,
	constants.DBPathRisk,
}

func main() {
	dryRun := flag.Bool("dry-run", false, "show what would be done, change nothing")
	dbOnly := flag.Bool("db-only", false, "delete the SQLite state only, leave queues untouched")
	queuesOnly := flag.Bool("queues-only", false, "purge RabbitMQ queues only, keep the SQLite state")
	recreate := flag.Bool("recreate", false, "delete the queues instead of purging them — required once after a topology change (e.g. adding dead-letter arguments); setup re-declares them with current arguments")
	flag.Parse()

	if *dbOnly && *queuesOnly {
		fatal("--db-only and --queues-only are mutually exclusive")
	}
	if *recreate && *dbOnly {
		fatal("--recreate touches the queues; it cannot be combined with --db-only")
	}

	if *dryRun {
		plan(*dbOnly, *queuesOnly, *recreate)
		return
	}

	fmt.Println("reset: returning the system to a virgin state")

	// Queues first — see the ordering note in the header comment.
	if !*dbOnly {
		resetQueues(*recreate)
	}

	if !*queuesOnly {
		deleteDatabases()
	}

	fmt.Println("\nreset complete. Next: ./start_script.sh — setup re-declares the")
	fmt.Println("topology and the services re-create empty databases on first boot.")
}

// plan prints what a real run would do, plus live queue depths when the
// broker is reachable.
func plan(dbOnly, queuesOnly, recreate bool) {
	fmt.Println("DRY RUN — nothing will be changed")

	switch {
	case dbOnly:
		fmt.Println("would touch queues: (skipped: --db-only)")
	case recreate:
		fmt.Println("would DELETE (not purge) queues — topology takes effect on next setup:")
		for _, q := range queues {
			fmt.Printf("    %s\n", q)
		}
	default:
		fmt.Println("would purge queues:")
		for _, q := range queues {
			fmt.Printf("    %s\n", q)
		}
	}
	switch {
	case dbOnly:
		fmt.Println("    (skipped: --db-only)")
	default:
		for _, q := range queues {
			fmt.Printf("    %s\n", q)
		}
	}

	fmt.Println("would delete files:")
	switch {
	case queuesOnly:
		fmt.Println("    (skipped: --queues-only)")
	default:
		for _, db := range dbFiles {
			fmt.Printf("    %s (+ -wal, -shm if present)\n", db)
		}
	}

	if !dbOnly {
		fmt.Println("live queue depths:")
		rabbit, err := messaging.NewRabbitMQ()
		if err != nil {
			fmt.Println("    broker unreachable — depths unknown (start RabbitMQ to see them)")
			return
		}
		defer rabbit.Close()

		ch, err := rabbit.Channel()
		if err != nil {
			fmt.Printf("    could not open channel: %v\n", err)
			return
		}
		defer ch.Close()

		for _, q := range queues {
			// Passive declare: no side effects, just asks the broker.
			qi, err := ch.QueueDeclarePassive(q, true, false, false, false, nil)
			if err != nil {
				fmt.Printf("    %-28s absent\n", q)
				continue
			}
			fmt.Printf("    %-28s %d ready, %d consumer(s)\n", q, qi.Messages, qi.Consumers)
		}
	}
}

// resetQueues empties every queue: purge (drop buffered messages, keep
// the queue and its arguments) or, in recreate mode, delete the queues
// outright so setup can re-declare them with different arguments —
// RabbitMQ refuses to change a live queue's arguments in place.
func resetQueues(recreate bool) {
	rabbit, err := messaging.NewRabbitMQ()
	if err != nil {
		fatal(fmt.Sprintf(
			"cannot reach RabbitMQ (%v).\n"+
				"A full reset needs the broker up so its queues can be purged; deleting\n"+
				"only the databases would leave buffered messages that re-seed state on\n"+
				"the next boot. Start RabbitMQ and re-run — or pass --db-only if you\n"+
				"really do want to keep the queues as they are.", err))
	}
	defer rabbit.Close()

	ch, err := rabbit.Channel()
	if err != nil {
		fatal(fmt.Sprintf("open channel: %v", err))
	}
	defer ch.Close()

	action := "purging"
	if recreate {
		action = "deleting (setup will re-declare with current arguments)"
	}
	fmt.Printf("\n[1/2] %s durable queues:\n", action)
	total := 0
	for _, q := range queues {
		var (
			n   int
			err error
		)
		if recreate {
			n, err = ch.QueueDelete(q, false, false, false)
		} else {
			n, err = ch.QueuePurge(q, false)
		}
		var aerr *amqp.Error
		switch {
		case err == nil:
			total += n
			fmt.Printf("    %-28s %d message(s) discarded\n", q, n)
		case errors.As(err, &aerr) && aerr.Code == amqp.NotFound:
			// Nothing to do; setup will (re)create it on next start.
			fmt.Printf("    %-28s absent (setup will declare it)\n", q)
		default:
			fatal(fmt.Sprintf("%s %s: %v", action, q, err))
		}
	}
	fmt.Printf("    total: %d message(s) removed from queues\n", total)
}

// deleteDatabases removes the exact SQLite files (db + -wal + -shm). It
// never touches anything else in data/; the directory itself is removed
// only if it ends up empty.
func deleteDatabases() {
	fmt.Println("\n[2/2] deleting SQLite state:")
	for _, db := range dbFiles {
		for _, suffix := range []string{"", "-wal", "-shm"} {
			p := db + suffix
			switch err := os.Remove(p); {
			case err == nil:
				fmt.Printf("    deleted %s\n", p)
			case errors.Is(err, fs.ErrNotExist):
				// fine — nothing there
			default:
				fatal(fmt.Sprintf("delete %s: %v\n(services still running? stop them first)", p, err))
			}
		}
	}
	// Tidy the data dir away if it is now empty; keep it if anything
	// else lives there.
	for _, dir := range parentDirs() {
		if dir == "." || dir == string(filepath.Separator) {
			fatal(fmt.Sprintf("safety stop: refusing to tidy directory %q", dir))
		}
		if err := os.Remove(dir); err == nil {
			fmt.Printf("    removed empty directory %s/\n", dir)
		}
	}
}

func parentDirs() []string {
	seen := map[string]bool{}
	var out []string
	for _, db := range dbFiles {
		d := filepath.Dir(db)
		if !seen[d] {
			seen[d] = true
			out = append(out, d)
		}
	}
	return out
}

func fatal(msg string) {
	fmt.Fprintln(os.Stderr, "reset: "+msg)
	os.Exit(1)
}
