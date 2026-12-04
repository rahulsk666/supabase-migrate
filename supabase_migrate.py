#!/usr/bin/env python3
"""
supabase-migrate: copy one Supabase project (SOURCE, e.g. production) to another
(TARGET) and keep it in sync until you switch over.

See README.md for usage and options.
"""

from migrator.cli import main

if __name__ == "__main__":
    main()
