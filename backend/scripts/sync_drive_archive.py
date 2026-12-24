"""Run a bounded queued archive batch, outside the live backend."""
import argparse
from app.market_data.drive_archive_catalog import ArchiveCatalog

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--remote", required=True)
    parser.add_argument("--scratch", required=True)
    parser.add_argument("--sealed-directory")
    parser.add_argument("--publish-manifest", action="store_true")
    parser.add_argument("--journal")
    parser.add_argument("--compressed-staging")
    parser.add_argument("--check-quota", action="store_true")
    args = parser.parse_args()
    from app.market_data.drive_archive_lock import archive_lock
    with archive_lock(args.catalog):
        run(args, parser=parser)

def run(args, parser=None):
    ArchiveCatalog(args.catalog).bind_remote(args.remote)
    def _fail(message: str):
        if parser is not None:
            parser.error(message)
        raise SystemExit(message)
    if args.check_quota:
        import json
        from app.market_data.drive_archive_quota import quota
        print("DRIVE_ARCHIVE_QUOTA=" + json.dumps(quota(args.remote), sort_keys=True))
    if args.compressed_staging and not args.sealed_directory:
        _fail("--compressed-staging requires --sealed-directory")
    if args.journal and not args.sealed_directory:
        _fail("--journal requires --sealed-directory")
    if args.journal:
        from app.market_data.drive_archive_daily import generate_daily
        print(f"DRIVE_ARCHIVE_GENERATED={generate_daily(args.journal, args.sealed_directory)}")
    catalog = ArchiveCatalog(args.catalog)
    if args.compressed_staging:
        from app.market_data.drive_archive_bundle import enroll_compressed
        print(f"DRIVE_ARCHIVE_COMPRESSED={enroll_compressed(catalog, args.sealed_directory, args.compressed_staging)}")
    elif args.sealed_directory:
        from app.market_data.drive_archive_enrollment import enroll_completed
        print(f"DRIVE_ARCHIVE_ENROLLED={enroll_completed(catalog, args.sealed_directory)}")
    import json
    from app.market_data.drive_archive_monitor import health
    try:
        count = catalog.sync(args.remote, args.scratch)
    finally:
        print("DRIVE_ARCHIVE_HEALTH=" + json.dumps(health(catalog, args.scratch), sort_keys=True))
    print(f"DRIVE_ARCHIVE_VERIFIED_BATCH={count}")
    if args.publish_manifest:
        import json
        from app.market_data.drive_archive_receipts import publish_receipt
        receipt = catalog.export_manifest(args.remote, args.scratch)
        key = publish_receipt(args.remote, receipt, args.scratch)
        print("DRIVE_ARCHIVE_MANIFEST=" + json.dumps(receipt, sort_keys=True))
        print(f"DRIVE_ARCHIVE_RECEIPT={key}")

if __name__ == "__main__":
    main()
