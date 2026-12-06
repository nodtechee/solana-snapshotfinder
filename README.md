# solana-snapshot-finder
Automatic search and download of snapshots for Solana  

This repository is based on [c29r3/solana-snapshot-finder](https://github.com/c29r3/solana-snapshot-finder) 0.3.9 and keeps its command line options. Version 0.4.0 fixes the following:

* A download interrupted by `wget` is no longer renamed into a snapshot archive: the temporary file is removed and the next node is tried.
* An error while measuring the speed of one node (timeout, HTTP error, dropped connection) skips only that node instead of aborting the whole pass.
* The limit of 15 nodes for the speed test works.
* `--threads-count` is used for the scan (before, the number of threads was the number of CPU cores).
* A local full snapshot is recognised: nodes with an incremental snapshot for that base are tried first, and only the incremental archive is downloaded.
* The full and the incremental snapshot are checked to be a pair (the incremental base slot equals the full snapshot slot), also when the node is asked again right before the download.
* For the incremental-only case the speed is measured on the incremental archive; if the whole file arrives during the speed test, the node is accepted.
* Every attempt builds the node list from scratch, `--num_of_retries` attempts are really made, and the exit code is 1 when no snapshot was downloaded (0 only after a successful download).

Version 0.4.1:

* `--slot` accepts only a snapshot exactly at that slot (before, a newer one also passed), and the checked file is downloaded without asking the node again.
* If the incremental snapshot of a node does not fit or its request fails, the full snapshot of the same node is still checked.
* A node that failed in one attempt is checked again in the next attempt (`--ip_blacklist` still excludes nodes for the whole run).
* Only non-empty files named `snapshot-<slot>-<hash>.tar.<zst|lz4|bz2|gz>` count as a local full snapshot; the list is rebuilt on every attempt.
* `wget` gives up on a stalled node after 60 seconds without data and 3 tries (the defaults were 900 seconds and 20 tries; Agave nodes do not resume downloads, so every try starts from the beginning). Each run uses its own temporary file name.
* `--snapshot_path` is created if it does not exist; if it is not writable the script stops at once with a clear message (exit code 1). If the log file cannot be opened, the log goes to stdout only.
* `--num_of_retries` must be 1 or more, `--sort_order` accepts only `latency` or `slots_diff`.
* The progress bar is closed explicitly: on Python 3.13 it crashed the interpreter at exit (exit code 139).

Version 0.4.2:

* A slow answer for the incremental snapshot (over `--max_latency`) no longer excludes the node: its full snapshot is still checked.
* If the newest snapshot that fits is the full snapshot already on disk, the script says so («nothing to download») and exits with 0. Nodes that offer only this snapshot are tried last, after all nodes with something newer.
* A newer incremental snapshot offered by the node right before the download is taken only if it passes the same checks: same base, not older, compressed, not in `--blacklist`, not ahead of the cluster. Otherwise the checked one is downloaded.
* New option `--max_download_time` (minutes, default 0 = no limit): a download of one file that takes longer is aborted, the temporary file is removed and the next node is tried.

Exit codes: 0 = a fitting snapshot is in `--snapshot_path` (downloaded now, or the local full snapshot is already the newest that fits), 1 = nothing fitting or the directory is not writable, 2 = wrong command line options.

After the download start the validator with `--no-snapshot-fetch`, otherwise it may decide that the local snapshot is too old (`--maximum-local-snapshot-age`, 2500 slots by default) and look for another one.

Also check online public RPC finder - https://solana.rpc-finder.com/

## Navigation  

* [Description](#what-exactly-does-the-script-do)
* [Getting Started]()
    - [Using docker](#run-via-docker)  
    - [Without docker](#without-docker)  
* [How to update](#update)

## What exactly does the script do:  
1. Finds all available RPCs  
2. Get the number of the current slot  
3. In multi-threaded mode, checks the slot numbers of all snapshots on all RPCs  
*The download speed is measured on at most 15 RPCs per attempt.
5. List of RPCs sorted by lowest latency
`slots_diff = current_slot - snapshot_slot`
5. Checks the download speed from RPC with the most recent snapshot. If `download_speed <min_download_speed`, then it checks the speed at the next node.  
6. Download snapshot  
```bash
options:
  -h, --help            show this help message and exit
  -t THREADS_COUNT, --threads-count THREADS_COUNT
                        the number of concurrently running threads that check snapshots for rpc nodes
  -r RPC_ADDRESS, --rpc_address RPC_ADDRESS
                        RPC address of the node from which the current slot number will be taken
                        https://api.mainnet-beta.solana.com
  --slot SLOT           search for a snapshot with a specific slot number (useful for network restarts)
  --version VERSION     search for a snapshot from a specific version node
  --wildcard_version WILDCARD_VERSION
                        search for a snapshot with a major / minor version e.g. 1.18 (excluding .23)
  --max_snapshot_age MAX_SNAPSHOT_AGE
                        How many slots ago the snapshot was created (in slots)
  --min_download_speed MIN_DOWNLOAD_SPEED
                        Minimum average snapshot download speed in megabytes
  --max_download_speed MAX_DOWNLOAD_SPEED
                        Maximum snapshot download speed in megabytes - https://github.com/c29r3/solana-
                        snapshot-finder/issues/11. Example: --max_download_speed 192
  --max_latency MAX_LATENCY
                        The maximum value of latency (milliseconds). If latency > max_latency --> skip
  --with_private_rpc    Enable adding and checking RPCs with the --private-rpc option.This slow down
                        checking and searching but potentially increases the number of RPCs from which
                        snapshots can be downloaded.
  --measurement_time MEASUREMENT_TIME
                        Time in seconds during which the script will measure the download speed
  --max_download_time MAX_DOWNLOAD_TIME
                        Maximum time in minutes for downloading one file; the download is aborted and the
                        next node is tried (0 = no limit)
  --snapshot_path SNAPSHOT_PATH
                        The location where the snapshot will be downloaded (absolute path). Example:
                        /home/ubuntu/solana/validator-ledger
  --num_of_retries NUM_OF_RETRIES
                        The number of retries if a suitable server for downloading the snapshot was not
                        found
  --sleep SLEEP         Sleep before next retry (seconds)
  --sort_order SORT_ORDER
                        Priority way to sort the found servers. latency or slots_diff
  -ipb IP_BLACKLIST, --ip_blacklist IP_BLACKLIST
                        Comma separated list of ip addresse (ip:port) that will be excluded from the scan.
                        Example: -ipb 1.1.1.1:8899,8.8.8.8:8899
  -b BLACKLIST, --blacklist BLACKLIST
                        If the same corrupted archive is constantly downloaded, you can exclude it. Specify
                        either the number of the slot you want to exclude, or the hash of the archive name.
                        You can specify several, separated by commas. Example: -b 135501350,135501360 or
                        --blacklist 135501350,some_hash
  -v, --verbose         increase output verbosity to DEBUG
```
![alt text](https://raw.githubusercontent.com/c29r3/solana-snapshot-finder/aec9a59a7517a5049fa702675bdc8c770acbef99/2021-07-23_22-38.png?raw=true)

### Without docker   
Install requirements  
```bash
sudo apt-get update && sudo apt-get install python3-venv git wget -y && git clone https://github.com/nodtechee/solana-snapshotfinder.git && cd solana-snapshotfinder && python3 -m venv venv && source ./venv/bin/activate && pip3 install -r requirements.txt
```

Start script  
Mainnet  
```python
python3 snapshot-finder.py --snapshot_path $HOME/solana/validator-ledger
``` 
`$HOME/solana/validator-ledger/` - path to your `validator-ledger`

TdS  
```python
python3 snapshot-finder.py --snapshot_path $HOME/solana/validator-ledger -r http://api.testnet.solana.com
``` 

### Run via docker  
The image is built from this repository (the `c29r3/solana-snapshot-finder` image on Docker Hub does not contain these fixes).  
```bash
sudo docker build -t solana-snapshotfinder https://github.com/nodtechee/solana-snapshotfinder.git
```

Mainnet  
```bash
sudo docker run -it --rm -v ~/solana/validator-ledger:/solana/snapshot --user $(id -u):$(id -g) solana-snapshotfinder --snapshot_path /solana/snapshot
```
*`~/solana/validator-ledger` - path to validator-ledger, where snapshots stored. `--user` must be able to write there: if the ledger directory belongs to root with mode 700, run as root (`--user 0:0`).*

TdS  
```bash
sudo docker run -it --rm -v ~/solana/validator-ledger:/solana/snapshot --user $(id -u):$(id -g) solana-snapshotfinder --snapshot_path /solana/snapshot -r http://api.testnet.solana.com
```

## Update  
Run the `docker build` command above again, or `git pull` in the cloned directory.
