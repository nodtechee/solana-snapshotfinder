# solana-snapshotfinder

Finds the fastest Solana RPC node with a fresh snapshot and downloads it to your validator's ledger folder.

Based on [c29r3/solana-snapshot-finder](https://github.com/c29r3/solana-snapshot-finder). Same options, many bugs fixed (see [Changes](#changes)).

## How it works

1. Gets the list of RPC nodes from the cluster.
2. Asks every node which snapshot it has and keeps the fresh ones.
3. Tests download speed on the closest nodes and picks one that is fast enough.
4. Downloads the full and incremental snapshot. If you already have the right full snapshot, it downloads only the incremental one.

## Install

```bash
sudo apt-get update && sudo apt-get install -y python3-venv git wget && git clone https://github.com/nodtechee/solana-snapshotfinder.git && cd solana-snapshotfinder && python3 -m venv venv && ./venv/bin/pip install -r requirements.txt
```

## Run

Mainnet:

```bash
./venv/bin/python snapshot-finder.py --snapshot_path /root/solana/validator-ledger
```

Testnet:

```bash
./venv/bin/python snapshot-finder.py --snapshot_path /root/solana/validator-ledger -r https://api.testnet.solana.com
```

Docker (build once, then run):

```bash
sudo docker build -t solana-snapshotfinder https://github.com/nodtechee/solana-snapshotfinder.git
sudo docker run -it --rm --user 0:0 -v /root/solana/validator-ledger:/solana/snapshot solana-snapshotfinder --snapshot_path /solana/snapshot
```

Use `--user 0:0` if the ledger folder belongs to root. Otherwise use the folder owner's uid:gid.

**After the download, start the validator with `--no-snapshot-fetch`.** Without it the validator may decide the snapshot is too old and look for another one.

## Useful options

| Option | Default | What it does |
|---|---|---|
| `-r` | mainnet RPC | RPC to get the node list from |
| `--snapshot_path` | `.` | Where to save the snapshot |
| `--min_download_speed` | 60 | Minimum speed, MB/s |
| `--max_snapshot_age` | 1300 | Maximum snapshot age, slots |
| `--max_latency` | 100 | Maximum node latency, ms (checked for every file that will be downloaded) |
| `--slot` | – | Download only a snapshot at exactly this slot (cluster restarts) |
| `--max_download_time` | 0 (off) | Give up on one file after this many minutes and try the next node |
| `--num_of_retries` | 5 | Number of attempts |
| `-ipb` / `-b` | – | Skip these nodes (ip:port) / these snapshots (exact slot or hash) |

Full list: `./venv/bin/python snapshot-finder.py --help`

## Exit codes

* `0`: the folder has a fitting snapshot and it is the one the validator will load. It was downloaded now, or it is your local file and a node serves the same file (same name and size). Any other archive the validator could pick instead is moved to `snapshot-finder-ignored/`. The finder does not unpack archives: the validator checks their contents when it loads them.
* `1`: nothing found, or the folder is not writable
* `2`: wrong options

So it is safe to chain: `snapshot-finder.py ... && systemctl start your-validator`

## Changes

Compared with the original 0.3.9:

* Broken or cut-off downloads are deleted, never left as a snapshot.
* Only `.tar.zst` and `.tar.lz4` archives are taken, the formats the validator can load.
* Empty or blacklisted archives in the folder are moved to `snapshot-finder-ignored/`, so the validator cannot load them by mistake.
* One bad node, or one broken entry in the node list, no longer stops the search.
* The full and incremental snapshots are checked to match each other.
* `--slot` means exactly that slot, and the validator gets exactly that slot (newer leftover archives are moved aside).
* If you have the full snapshot already (same name and size as on the node), only the incremental one is downloaded.
* Stalled downloads give up after 60 seconds without data.
* Real exit codes, clear error when the folder is not writable.
* `--threads-count` works, Python 3.13 no longer crashes on exit.

## License

GPL-3.0, same as the original.
