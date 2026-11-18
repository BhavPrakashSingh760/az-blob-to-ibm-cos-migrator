#!/usr/bin/env python3
"""Entry point: python3 azure_to_ibm_cos.py --config config.yaml --dry-run|--execute|--retry-failed|--verify-only"""
import sys

from a2c.cli import main

if __name__ == "__main__":
    sys.exit(main())
