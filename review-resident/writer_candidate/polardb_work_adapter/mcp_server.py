#!/usr/bin/env python3
"""Work query MCP: isolated read-only feedback release; shared work adapter remains unchanged."""
import runpy
import sys
sys.path.insert(0, "/PATH/TO/CONFIGURE/runtime/polardb")
runpy.run_path("/PATH/TO/CONFIGURE/adapter/mcp_server.py", run_name="__main__")
