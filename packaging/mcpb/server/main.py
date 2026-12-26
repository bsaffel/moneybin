"""Start the installed MoneyBin MCP server for Claude Desktop."""

import sys

from moneybin.cli.main import main

if __name__ == "__main__":
    sys.argv = ["moneybin", "mcp", "serve"]
    main()
