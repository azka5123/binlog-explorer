package cmd

const (
	reset     = "\033[0m"
	bold      = "\033[1m"
	dim       = "\033[2m"
	fgGreen   = "\033[32m"
	fgYellow  = "\033[33m"
	fgRed     = "\033[31m"
	fgCyan    = "\033[36m"
	fgMagenta = "\033[35m"
	fgBlue    = "\033[34m"
	fgWhite   = "\033[97m"
	bgGreen   = "\033[42m"
	bgYellow  = "\033[43m"
	bgRed     = "\033[41m"
	bgBlue    = "\033[44m"
)

func separator() string {
	return dim + "────────────────────────────────────────────────────────────" + reset
}

func actionBadge(action string) string {
	switch action {
	case "INSERT":
		return bgGreen + fgWhite + bold + " INSERT " + reset
	case "UPDATE":
		return bgYellow + "\033[30m" + bold + " UPDATE " + reset
	case "DELETE":
		return bgRed + fgWhite + bold + " DELETE " + reset
	default:
		return bgBlue + fgWhite + bold + " " + action + " " + reset
	}
}
