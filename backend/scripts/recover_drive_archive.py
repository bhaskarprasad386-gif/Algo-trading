"""Explicit off-market recovery into a separate catalog."""
import argparse
from app.market_data.drive_archive_catalog import ArchiveCatalog
from app.market_data.drive_archive_lock import archive_lock
from app.market_data.drive_archive_receipts import discover_receipts, recover_receipt

def main():
    parser=argparse.ArgumentParser()
    parser.add_argument("--catalog",required=True)
    parser.add_argument("--remote",required=True)
    parser.add_argument("--scratch",required=True)
    parser.add_argument("--receipt")
    args=parser.parse_args()
    with archive_lock(args.catalog):
        if not args.receipt:
            for key in discover_receipts(args.remote):
                print(key)
            return
        catalog=ArchiveCatalog(args.catalog)
        print("DRIVE_ARCHIVE_RECOVERED="+str(recover_receipt(args.remote,args.receipt,catalog,args.scratch)))

if __name__=="__main__":
    main()
