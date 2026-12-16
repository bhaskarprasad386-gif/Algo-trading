"""Run a bounded queued archive batch, outside the live backend."""
import argparse
from app.market_data.drive_archive_catalog import ArchiveCatalog

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--remote", required=True)
    parser.add_argument("--scratch", required=True)
    args = parser.parse_args()
    count = ArchiveCatalog(args.catalog).sync(args.remote, args.scratch)
    print(f"DRIVE_ARCHIVE_VERIFIED_BATCH={count}")

if __name__ == "__main__":
    main()
