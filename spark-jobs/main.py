"""spark-submit entry file (spark-submit needs a Python file, not a module)."""

from lakehouse_jobs.cli import main

if __name__ == "__main__":
    main()
