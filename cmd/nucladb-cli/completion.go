package main

import (
	"fmt"
	"os"
)

// bashCompletion also backs zsh, via bashcompinit — the well-known
// cross-shell trick, avoids maintaining two near-identical scripts.
const bashCompletion = `_nucladb_cli() {
  local cur cmds
  cur="${COMP_WORDS[COMP_CWORD]}"
  cmds="quickstart create-tenant tenants set-quota delete-tenant create-key keys revoke-key insert import batch-upsert get update-metadata list count search delete ping completion"
  if [ "$COMP_CWORD" -eq 1 ]; then
    COMPREPLY=( $(compgen -W "$cmds" -- "$cur") )
    return
  fi
  case "${COMP_WORDS[1]}" in
    create-tenant) COMPREPLY=( $(compgen -W "-id -max-vectors -max-qps -dim -metric -index -json" -- "$cur") ) ;;
    tenants)       COMPREPLY=( $(compgen -W "-json" -- "$cur") ) ;;
    set-quota)     COMPREPLY=( $(compgen -W "-id -max-vectors -max-qps" -- "$cur") ) ;;
    delete-tenant) COMPREPLY=( $(compgen -W "-id" -- "$cur") ) ;;
    create-key)    COMPREPLY=( $(compgen -W "-name -tenants -admin -ttl -json" -- "$cur") ) ;;
    keys)          COMPREPLY=( $(compgen -W "-json" -- "$cur") ) ;;
    revoke-key)    COMPREPLY=( $(compgen -W "-id" -- "$cur") ) ;;
    get)           COMPREPLY=( $(compgen -W "-id -tenant -json" -- "$cur") ) ;;
    update-metadata) COMPREPLY=( $(compgen -W "-id -tenant -meta" -- "$cur") ) ;;
    list)          COMPREPLY=( $(compgen -W "-tenant -page-size" -- "$cur") ) ;;
    count)         COMPREPLY=( $(compgen -W "-tenant" -- "$cur") ) ;;
    insert)        COMPREPLY=( $(compgen -W "-id -vector -tenant -meta -json" -- "$cur") ) ;;
    batch-upsert|import) COMPREPLY=( $(compgen -W "-file -tenant -batch -json" -- "$cur") ) ;;
    search)        COMPREPLY=( $(compgen -W "-vector -top-k -k -ef -tenant -filter -where -json" -- "$cur") ) ;;
    delete)        COMPREPLY=( $(compgen -W "-id -tenant -json" -- "$cur") ) ;;
    ping)          COMPREPLY=( $(compgen -W "-json" -- "$cur") ) ;;
    completion)    COMPREPLY=( $(compgen -W "bash zsh fish" -- "$cur") ) ;;
  esac
}
complete -F _nucladb_cli nucladb-cli
`

const zshCompletion = `autoload -Uz bashcompinit && bashcompinit
` + bashCompletion

const fishCompletion = `complete -c nucladb-cli -n "__fish_use_subcommand" -a quickstart -d "Try every command against a throwaway local server"
complete -c nucladb-cli -n "__fish_use_subcommand" -a create-tenant -d "Provision a new tenant"
complete -c nucladb-cli -n "__fish_use_subcommand" -a tenants -d "List tenants"
complete -c nucladb-cli -n "__fish_use_subcommand" -a set-quota -d "Change a tenant's quota"
complete -c nucladb-cli -n "__fish_use_subcommand" -a delete-tenant -d "Drop a tenant and its data"
complete -c nucladb-cli -n "__fish_use_subcommand" -a create-key -d "Issue an API key"
complete -c nucladb-cli -n "__fish_use_subcommand" -a keys -d "List issued API keys"
complete -c nucladb-cli -n "__fish_use_subcommand" -a revoke-key -d "Revoke an API key"
complete -c nucladb-cli -n "__fish_use_subcommand" -a insert -d "Insert or update a vector"
complete -c nucladb-cli -n "__fish_use_subcommand" -a get -d "Read one vector"
complete -c nucladb-cli -n "__fish_use_subcommand" -a update-metadata -d "Replace a vector's metadata"
complete -c nucladb-cli -n "__fish_use_subcommand" -a list -d "Print every stored id"
complete -c nucladb-cli -n "__fish_use_subcommand" -a count -d "Print the vector count"
complete -c nucladb-cli -n "__fish_use_subcommand" -a import -d "Add many vectors from JSON or JSON lines"
complete -c nucladb-cli -n "__fish_use_subcommand" -a batch-upsert -d "Same as import"
complete -c nucladb-cli -n "__fish_use_subcommand" -a search -d "Find nearest neighbors"
complete -c nucladb-cli -n "__fish_use_subcommand" -a delete -d "Delete a vector by id"
complete -c nucladb-cli -n "__fish_use_subcommand" -a ping -d "Check the server is reachable"
complete -c nucladb-cli -n "__fish_use_subcommand" -a completion -d "Print a shell completion script"
complete -c nucladb-cli -n "__fish_seen_subcommand_from create-tenant" -l id -l max-vectors -l max-qps -l dim -l metric -l index -l json
complete -c nucladb-cli -n "__fish_seen_subcommand_from tenants" -l json
complete -c nucladb-cli -n "__fish_seen_subcommand_from set-quota" -l id -l max-vectors -l max-qps
complete -c nucladb-cli -n "__fish_seen_subcommand_from delete-tenant" -l id
complete -c nucladb-cli -n "__fish_seen_subcommand_from create-key" -l name -l tenants -l admin -l ttl -l json
complete -c nucladb-cli -n "__fish_seen_subcommand_from keys" -l json
complete -c nucladb-cli -n "__fish_seen_subcommand_from revoke-key" -l id
complete -c nucladb-cli -n "__fish_seen_subcommand_from get" -l id -l tenant -l json
complete -c nucladb-cli -n "__fish_seen_subcommand_from update-metadata" -l id -l tenant -l meta
complete -c nucladb-cli -n "__fish_seen_subcommand_from list" -l tenant -l page-size
complete -c nucladb-cli -n "__fish_seen_subcommand_from count" -l tenant
complete -c nucladb-cli -n "__fish_seen_subcommand_from insert" -l id -l vector -l tenant -l meta -l json
complete -c nucladb-cli -n "__fish_seen_subcommand_from batch-upsert import" -l file -l tenant -l batch -l json
complete -c nucladb-cli -n "__fish_seen_subcommand_from search" -l vector -l top-k -l k -l ef -l tenant -l filter -l where -l json
complete -c nucladb-cli -n "__fish_seen_subcommand_from delete" -l id -l tenant -l json
complete -c nucladb-cli -n "__fish_seen_subcommand_from ping" -l json
complete -c nucladb-cli -n "__fish_seen_subcommand_from completion" -a "bash zsh fish"
`

func runCompletion(args []string) error {
	if len(args) != 1 {
		return fmt.Errorf("completion: usage: nucladb-cli completion <bash|zsh|fish>")
	}
	var script, howto string
	switch args[0] {
	case "bash":
		script = bashCompletion
		howto = `echo 'source <(nucladb-cli completion bash)' >> ~/.bashrc`
	case "zsh":
		script = zshCompletion
		howto = `echo 'source <(nucladb-cli completion zsh)' >> ~/.zshrc`
	case "fish":
		script = fishCompletion
		howto = `nucladb-cli completion fish > ~/.config/fish/completions/nucladb-cli.fish`
	default:
		return fmt.Errorf("completion: unknown shell %q (want bash, zsh, or fish)", args[0])
	}
	fmt.Fprintf(os.Stderr, "# add this to your shell config, then restart your shell:\n#   %s\n", howto)
	fmt.Print(script)
	return nil
}
