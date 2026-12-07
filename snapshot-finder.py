import os
import re
import requests
import time
import shutil
import math
import json
import sys
import argparse
import logging
import subprocess
from pathlib import Path
from requests import ReadTimeout, ConnectTimeout, HTTPError, Timeout, ConnectionError
from tqdm import tqdm
from multiprocessing.dummy import Pool as ThreadPool
import statistics

parser = argparse.ArgumentParser(description='Solana snapshot finder')
parser.add_argument('-t', '--threads-count', default=1000, type=int,
    help='the number of concurrently running threads that check snapshots for rpc nodes')
parser.add_argument('-r', '--rpc_address',
    default='https://api.mainnet-beta.solana.com', type=str,
    help='RPC address of the node from which the current slot number will be taken\n'
         'https://api.mainnet-beta.solana.com')

parser.add_argument("--slot", default=0, type=int,
                     help="search for a snapshot with a specific slot number (useful for network restarts)")
parser.add_argument("--version", default=None, help="search for a snapshot from a specific version node")
parser.add_argument("--wildcard_version", default=None, help="search for a snapshot with a major / minor version e.g. 1.18 (excluding .23)")
parser.add_argument('--max_snapshot_age', default=1300, type=int, help='How many slots ago the snapshot was created (in slots)')
parser.add_argument('--min_download_speed', default=60, type=int, help='Minimum average snapshot download speed in megabytes')
parser.add_argument('--max_download_speed', type=int,
help='Maximum snapshot download speed in megabytes - https://github.com/c29r3/solana-snapshot-finder/issues/11. Example: --max_download_speed 192')
parser.add_argument('--max_latency', default=100, type=int, help='The maximum value of latency (milliseconds). If latency > max_latency --> skip')
parser.add_argument('--with_private_rpc', action="store_true", help='Enable adding and checking RPCs with the --private-rpc option.This slow down checking and searching but potentially increases'
                    ' the number of RPCs from which snapshots can be downloaded.')
parser.add_argument('--measurement_time', default=7, type=int, help='Time in seconds during which the script will measure the download speed')
parser.add_argument('--snapshot_path', type=str, default=".", help='The location where the snapshot will be downloaded (absolute path).'
                                                                     ' Example: /home/ubuntu/solana/validator-ledger')
parser.add_argument('--max_download_time', default=0, type=int, help='Maximum time in minutes for downloading one file; the download is aborted and the next node is tried (0 = no limit)')
parser.add_argument('--num_of_retries', default=5, type=int, help='The number of retries if a suitable server for downloading the snapshot was not found')
parser.add_argument('--sleep', default=7, type=int, help='Sleep before next retry (seconds)')
parser.add_argument('--sort_order', default='latency', type=str, choices=['latency', 'slots_diff'], help='Priority way to sort the found servers. latency or slots_diff')
parser.add_argument('-ipb', '--ip_blacklist', default='', type=str, help='Comma separated list of ip addresse (ip:port) that will be excluded from the scan. Example: -ipb 1.1.1.1:8899,8.8.8.8:8899')
parser.add_argument('-b', '--blacklist', default='', type=str, help='If the same corrupted archive is constantly downloaded, you can exclude it.'
                    ' Specify either the number of the slot you want to exclude, or the hash of the archive name. '
                    'You can specify several, separated by commas. Example: -b 135501350,135501360 or --blacklist 135501350,some_hash')
parser.add_argument("-v", "--verbose", help="increase output verbosity to DEBUG", action="store_true")
args = parser.parse_args()
if args.num_of_retries < 1:
    parser.error('--num_of_retries must be 1 or more')
if args.max_download_time < 0:
    parser.error('--max_download_time must be 0 (no limit) or more')

DEFAULT_HEADERS = {"Content-Type": "application/json"}
RPC = args.rpc_address
SPECIFIC_SLOT = int(args.slot)
SPECIFIC_VERSION = args.version
WILDCARD_VERSION = args.wildcard_version
MAX_SNAPSHOT_AGE_IN_SLOTS = args.max_snapshot_age
WITH_PRIVATE_RPC = args.with_private_rpc
THREADS_COUNT = args.threads_count
MIN_DOWNLOAD_SPEED_MB = args.min_download_speed
MAX_DOWNLOAD_SPEED_MB = args.max_download_speed
SPEED_MEASURE_TIME_SEC = args.measurement_time
MAX_LATENCY = args.max_latency
MAX_DOWNLOAD_TIME_SEC = args.max_download_time * 60
SNAPSHOT_PATH = args.snapshot_path if args.snapshot_path[-1] != '/' else args.snapshot_path[:-1]
NUM_OF_MAX_ATTEMPTS = args.num_of_retries
SLEEP_BEFORE_RETRY = args.sleep
NUM_OF_ATTEMPTS = 1
SORT_ORDER = args.sort_order
BLACKLIST = str(args.blacklist).split(",")
IP_BLACKLIST = str(args.ip_blacklist).split(",")
FULL_LOCAL_SNAP_SLOT = 0
# name as a node announces it ('/snapshot-<slot>-<hash>.tar.zst') and path of the local full snapshot in use
FULL_LOCAL_SNAP_NAME = None
FULL_LOCAL_SNAP_PATH = None
# wget: give up on a stalled node after 60 s without data and 3 tries (defaults are 900 s and 20 tries;
# Agave RPC nodes do not support HTTP Range, so every retry starts the file from the beginning)
WGET_LIMITS = ['--tries=3', '--read-timeout=60']

current_slot = 0
DISCARDED_BY_ARCHIVE_TYPE = 0
DISCARDED_BY_LATENCY = 0
DISCARDED_BY_SLOT = 0
DISCARDED_BY_VERSION = 0
DISCARDED_BY_UNKNW_ERR = 0
DISCARDED_BY_TIMEOUT = 0
DISCARDED_BY_PAIR = 0
DISCARDED_BY_BLACKLIST = 0
FULL_LOCAL_SNAPSHOTS = []
# skip servers that do not fit the filters so as not to check them again
unsuitable_servers = set()
# The snapshot directory must exist and be writable before anything else (the log file lives there too)
try:
    Path(SNAPSHOT_PATH).mkdir(parents=True, exist_ok=True)
    _perm_test = f'{SNAPSHOT_PATH}/write_perm_test-{os.getpid()}'
    with open(_perm_test, 'w'):
        pass
    os.remove(_perm_test)
except OSError as permErr:
    print(f'ERROR: cannot write to {SNAPSHOT_PATH} as uid {os.getuid()}: {permErr}\n'
          f'Run the script as the owner of this directory (in docker: --user 0:0 for a root-owned ledger).', file=sys.stderr)
    sys.exit(1)

# Configure Logging
logging.getLogger('urllib3').setLevel(logging.WARNING)
log_handlers = [logging.StreamHandler(sys.stdout)]
try:
    log_handlers.append(logging.FileHandler(f'{SNAPSHOT_PATH}/snapshot-finder.log'))
except OSError as logErr:
    print(f'WARNING: cannot open {SNAPSHOT_PATH}/snapshot-finder.log ({logErr}), logging to stdout only', file=sys.stderr)
logging.basicConfig(
    level=logging.DEBUG if args.verbose else logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=log_handlers,
)
logger = logging.getLogger(__name__)


def convert_size(size_bytes):
   if size_bytes == 0:
    return "0B"
   size_name = ("B", "KB", "MB", "GB", "TB", "PB", "EB", "ZB", "YB")
   i = int(math.floor(math.log(size_bytes, 1024)))
   p = math.pow(1024, i)
   s = round(size_bytes / p, 2)
   return "%s %s" % (s, size_name[i])


def measure_speed(url: str, measure_time: int, request_path: str = '/snapshot.tar.bz2'):
    # Returns (speed in bytes per second, finished). speed is 0 if the node failed.
    # finished is True if the whole file arrived within measure_time (a small incremental snapshot):
    # then the rate is not meaningful, but the file can obviously be downloaded fast enough.
    # Any error here must only skip this node, not abort the whole search.
    logging.debug('measure_speed()')
    url = f'http://{url}{request_path}'
    finished = False
    total_loaded = 0
    speeds = []
    start_time = time.monotonic_ns()
    try:
        with requests.get(url, stream=True, timeout=measure_time+2) as r:
            r.raise_for_status()
            start_time = time.monotonic_ns()
            last_time = start_time
            loaded = 0
            for chunk in r.iter_content(chunk_size=81920):
                curtime = time.monotonic_ns()

                worktime = (curtime - start_time) / 1000000000
                if worktime >= measure_time:
                    break

                delta = (curtime - last_time) / 1000000000
                loaded += len(chunk)
                total_loaded += len(chunk)
                if delta > 1:
                    estimated_bytes_per_second = loaded * (1 / delta)
                    speeds.append(estimated_bytes_per_second)

                    last_time = curtime
                    loaded = 0
            else:
                # the loop was not interrupted by the time limit: the server sent the whole file
                content_length = int(r.headers.get('content-length', 0) or 0)
                finished = content_length > 0 and total_loaded >= content_length

    except Exception as speedErr:
        logger.info(f'Speed measurement failed for {url}: {speedErr}')
        return 0, False

    if speeds:
        return statistics.median(speeds), finished

    # the stream ended or stalled before a full one-second sample was collected
    elapsed = (time.monotonic_ns() - start_time) / 1000000000
    if total_loaded > 0 and elapsed > 0:
        return total_loaded / elapsed, finished
    return 0, False


def do_request(url_: str, method_: str = 'GET', data_: str = '', timeout_: int = 3,
               headers_: dict = None):
    global DISCARDED_BY_UNKNW_ERR
    global DISCARDED_BY_TIMEOUT
    r = ''
    if headers_ is None:
        headers_ = DEFAULT_HEADERS

    try:
        if method_.lower() == 'get':
            r = requests.get(url_, headers=headers_, timeout=(timeout_, timeout_))
        elif method_.lower() == 'post':
            r = requests.post(url_, headers=headers_, data=data_, timeout=(timeout_, timeout_))
        elif method_.lower() == 'head':
            r = requests.head(url_, headers=headers_, timeout=(timeout_, timeout_))
        # print(f'{r.content, r.status_code, r.text}')
        return r

    except (ReadTimeout, ConnectTimeout, HTTPError, Timeout, ConnectionError) as reqErr:
        # logger.debug(f'error in do_request(): {reqErr=}')
        DISCARDED_BY_TIMEOUT += 1
        return f'error in do_request(): {reqErr}'

    except Exception as unknwErr:
        DISCARDED_BY_UNKNW_ERR += 1
        return f'error in do_request(): {unknwErr}'


def get_current_slot():
    logger.debug("get_current_slot()")
    d = '{"jsonrpc":"2.0","id":1, "method":"getSlot"}'
    try:
        r = do_request(url_=RPC, method_='post', data_=d, timeout_=25)
        if isinstance(r, str):
            # timeout or connection error: do_request returned the error text
            logger.error(f'Can\'t get current slot: {r}')
            return None
        if 'result' in str(r.text):
            return r.json()["result"]
        else:
            logger.error(f'Can\'t get current slot')
            logger.debug(r.status_code)
            return None

    except (ReadTimeout, ConnectTimeout, HTTPError, Timeout, ConnectionError) as connectErr:
        logger.debug(f'Can\'t get current slot\n{connectErr}')
    except Exception as unknwErr:
        logger.error(f'Can\'t get current slot\n{unknwErr}')
        return None


def get_all_rpc_ips():
    global DISCARDED_BY_VERSION

    logger.debug("get_all_rpc_ips()")
    d = '{"jsonrpc":"2.0", "id":1, "method":"getClusterNodes"}'
    r = do_request(url_=RPC, method_='post', data_=d, timeout_=25)
    if isinstance(r, str):
        # timeout or connection error: do_request returned the error text
        logger.error(f'Can\'t get RPC ip addresses: {r}')
        return []
    try:
        answer = r.json()
    except ValueError:
        answer = None
    cluster_nodes = answer.get("result") if isinstance(answer, dict) else None
    if isinstance(cluster_nodes, list):
        rpc_ips = []
        for node in cluster_nodes:
            # one bad entry (no address, unexpected format) must not stop the search over the whole list
            if not isinstance(node, dict):
                continue
            version = node.get("version") if isinstance(node.get("version"), str) else None
            rpc, gossip = node.get("rpc"), node.get("gossip")
            if (WILDCARD_VERSION is not None and version and WILDCARD_VERSION not in version) or \
               (SPECIFIC_VERSION is not None and version and version != SPECIFIC_VERSION):
                DISCARDED_BY_VERSION += 1
                continue
            if isinstance(rpc, str) and rpc:
                rpc_ips.append(rpc)
            elif WITH_PRIVATE_RPC is True and isinstance(gossip, str) and gossip:
                gossip_ip = gossip.rsplit(":", 1)[0]
                rpc_ips.append(f'{gossip_ip}:8899')

        rpc_ips = list(set(rpc_ips))
        logger.debug(f'RPC_IPS LEN before blacklisting {len(rpc_ips)}')
        # removing blacklisted ip addresses
        if IP_BLACKLIST is not None:
            rpc_ips = list(set(rpc_ips) - set(IP_BLACKLIST))
        logger.debug(f'RPC_IPS LEN after blacklisting {len(rpc_ips)}')
        return rpc_ips

    else:
        logger.error(f'Can\'t get RPC ip addresses {getattr(r, "text", r)}')
        return []


def head_location(url: str):
    # HEAD request without following the redirect --> (location, latency in ms) or None
    r = do_request(url_=url, method_='head', timeout_=1)
    if isinstance(r, str) or 'location' not in r.headers:
        return None
    return r.headers['location'], r.elapsed.total_seconds() * 1000


def snapshot_slot_ok(slot: int, rpc_address: str) -> bool:
    # with --slot the snapshot must be exactly at that slot, otherwise not older than --max_snapshot_age
    if SPECIFIC_SLOT != 0:
        return slot == SPECIFIC_SLOT
    slots_diff = current_slot - slot
    if slots_diff < -100:
        logger.error(f'Something wrong with this snapshot\\rpc_node - {slots_diff=}. This node will be skipped {rpc_address=}')
        return False
    return slots_diff <= MAX_SNAPSHOT_AGE_IN_SLOTS


def get_snapshot_slot(rpc_address: str):
    global DISCARDED_BY_ARCHIVE_TYPE
    global DISCARDED_BY_LATENCY
    global DISCARDED_BY_SLOT
    global DISCARDED_BY_PAIR
    global DISCARDED_BY_BLACKLIST

    pbar.update(1)
    url = f'http://{rpc_address}/snapshot.tar.bz2'
    inc_url = f'http://{rpc_address}/incremental-snapshot.tar.bz2'
    reason = None
    try:
        # 1. incremental snapshot (on top of the local full snapshot or together with the node's full snapshot)
        inc = head_location(inc_url)
        if inc is not None:
            inc_location, latency = inc
            slots = parse_incremental_slots(inc_location)
            if latency > MAX_LATENCY:
                # only this answer was slow: the full snapshot of the same node is still checked below
                reason = 'latency'
            elif slots is None:
                reason = 'archive'
            elif is_blacklisted(inc_location):
                reason = 'blacklist'
            elif not snapshot_slot_ok(slots[1], rpc_address):
                reason = 'slot'
            else:
                full = head_location(url)
                if full is not None:
                    full_location, full_latency = full
                    # the incremental snapshot is usable only on top of the full snapshot it was built from
                    if FULL_LOCAL_SNAP_NAME is not None and full_location == FULL_LOCAL_SNAP_NAME and slots[0] == FULL_LOCAL_SNAP_SLOT:
                        # the node has exactly our local full snapshot (same slot and hash): only the incremental is needed
                        json_data["rpc_nodes"].append({
                            "snapshot_address": rpc_address,
                            "slots_diff": current_slot - slots[1],
                            "latency": latency,
                            "files_to_download": [inc_location]
                        })
                        return
                    if full_latency > MAX_LATENCY:
                        # both files are downloaded from this node: the full answer must be fast enough too
                        reason = 'latency'
                    elif parse_full_slot(full_location) != slots[0]:
                        logger.debug(f'Incompatible pair on {rpc_address=}: {inc_location} is based on {slots[0]}, full is {full_location}')
                        reason = 'pair'
                    elif is_blacklisted(full_location):
                        reason = 'blacklist'
                    else:
                        json_data["rpc_nodes"].append({
                            "snapshot_address": rpc_address,
                            "slots_diff": current_slot - slots[1],
                            "latency": latency,
                            "files_to_download": [inc_location, full_location],
                        })
                        return
            # the incremental snapshot did not fit: the full snapshot alone may still fit (e.g. with --slot)

        # 2. full snapshot alone (also when the incremental request failed or timed out)
        full = head_location(url)
        if full is not None:
            full_location, latency = full
            full_slot = parse_full_slot(full_location)
            if full_slot is None:
                reason = reason or 'archive'
            elif is_blacklisted(full_location):
                reason = 'blacklist'
            elif latency > MAX_LATENCY:
                DISCARDED_BY_LATENCY += 1
                return None
            elif snapshot_slot_ok(full_slot, rpc_address):
                json_data["rpc_nodes"].append({
                    "snapshot_address": rpc_address,
                    "slots_diff": current_slot - full_slot,
                    "latency": latency,
                    "files_to_download": [full_location],
                    # the same full snapshot (slot and hash) is already on disk: this node gives nothing new
                    "nothing_new": FULL_LOCAL_SNAP_NAME is not None and full_location == FULL_LOCAL_SNAP_NAME,
                })
                return
            else:
                reason = reason or 'slot'

        if reason == 'latency':
            DISCARDED_BY_LATENCY += 1
        elif reason == 'pair':
            DISCARDED_BY_PAIR += 1
        elif reason == 'slot':
            DISCARDED_BY_SLOT += 1
        elif reason == 'archive':
            DISCARDED_BY_ARCHIVE_TYPE += 1
        elif reason == 'blacklist':
            DISCARDED_BY_BLACKLIST += 1
        return None

    except Exception as getSnapErr_:
        logger.debug(f'get_snapshot_slot({rpc_address}) failed: {getSnapErr_}')
        return None


# Snapshot archive names exactly as Agave writes, serves and loads them (agave snapshots/src/paths.rs):
# only .tar.zst and .tar.lz4. A node answers with '/<name>'; local file names are checked as '/' + name.
ARCHIVE_EXT = r'\.tar\.(?:zst|lz4)'
FULL_NAME_RE = re.compile(r'^/snapshot-(\d+)-([A-Za-z0-9]+)' + ARCHIVE_EXT + r'$')
INCREMENTAL_NAME_RE = re.compile(r'^/incremental-snapshot-(\d+)-(\d+)-([A-Za-z0-9]+)' + ARCHIVE_EXT + r'$')
# The validator looks for archives in the snapshot folder and in its 'remote' subfolder.
# Empty or blacklisted archives are moved here, so that the validator cannot pick them instead of the downloaded ones.
IGNORED_DIR_NAME = 'snapshot-finder-ignored'


def parse_full_slot(location: str):
    # '/snapshot-<slot>-<hash>.tar.zst' --> slot (int), None for any other name (also without the leading '/')
    m = FULL_NAME_RE.match(str(location))
    return int(m.group(1)) if m else None


def parse_incremental_slots(location: str):
    # '/incremental-snapshot-<base slot>-<slot>-<hash>.tar.zst' --> (base slot, slot), None for any other name (also without the leading '/')
    m = INCREMENTAL_NAME_RE.match(str(location))
    return (int(m.group(1)), int(m.group(2))) if m else None


def is_blacklisted(text) -> bool:
    # --blacklist: slot numbers or archive hashes. An entry must equal a whole slot or hash in an archive name
    # (-b 9990 must not hit snapshot-999000-...). text is one name or a list of names.
    if BLACKLIST == ['']:
        return False
    fields = set()
    for name in re.findall(r'(?:incremental-)?snapshot-[0-9A-Za-z.-]+', str(text)):
        fields.update(re.split(r'[-.]', name))
    return any(b and b in fields for b in BLACKLIST)


def refreshed_incremental_ok(location: str, checked_base: int, checked_slot: int) -> bool:
    # A newer incremental snapshot offered right before the download must pass the same checks as the checked one:
    # same base, not older, compressed archive, not blacklisted, not ahead of the cluster.
    slots = parse_incremental_slots(location)
    if slots is None or slots[0] != checked_base or slots[1] < checked_slot:
        return False
    if is_blacklisted(location):
        return False
    cluster_slot = get_current_slot()
    if cluster_slot is not None and slots[1] - cluster_slot > 100:
        return False
    return True


def move_aside(local_path: str, problem: str) -> bool:
    # Move an archive the validator must not load to IGNORED_DIR_NAME (never deleted, never overwriting another file).
    # An archive from 'remote' goes to IGNORED_DIR_NAME/remote.
    sub = 'remote/' if os.path.dirname(os.path.abspath(local_path)) == os.path.abspath(f'{SNAPSHOT_PATH}/remote') else ''
    target_dir = f'{SNAPSHOT_PATH}/{IGNORED_DIR_NAME}/{sub}'.rstrip('/')
    name = os.path.basename(local_path)
    target = f'{target_dir}/{name}'
    n = 1
    while os.path.exists(target):
        target = f'{target_dir}/{name}.{n}'
        n += 1
    try:
        os.makedirs(target_dir, exist_ok=True)
        os.rename(local_path, target)
    except OSError as moveErr:
        logger.error(f'Local archive {local_path} ({problem}) could be loaded by the validator, but it cannot be moved'
                     f' to {target_dir}: {moveErr}. Move or delete it and start again')
        return False
    logger.warning(f'Local archive {local_path} ({problem}) --> moved to {target} so that the validator does not load it')
    return True


def keep_only_chosen_full(chosen_path: str, chosen_inc_path: str = None) -> bool:
    # Agave loads the full archive with the highest slot found in the folder or in 'remote' (ties: any of them),
    # then the incremental archive with the highest slot built on that full one.
    # Before reporting success, every other archive the validator could pick instead is moved aside:
    # full archives with the same or a higher slot, and incremental archives on the chosen base with the same or a
    # higher slot than the chosen incremental (all of them if no incremental was chosen, e.g. with --slot).
    # So the validator loads exactly the snapshot chosen here.
    if not chosen_path:
        return True
    chosen_slot = parse_full_slot('/' + os.path.basename(chosen_path))
    chosen_inc_slot = parse_incremental_slots('/' + os.path.basename(chosen_inc_path))[1] if chosen_inc_path else 0
    keep = {os.path.abspath(p) for p in (chosen_path, chosen_inc_path) if p}
    for folder in (SNAPSHOT_PATH, f'{SNAPSHOT_PATH}/remote'):
        if not os.path.isdir(folder):
            continue
        for name in sorted(os.listdir(folder)):
            local_path = f'{folder}/{name}'
            if os.path.abspath(local_path) in keep or not os.path.isfile(local_path):
                continue
            slot = parse_full_slot('/' + name)
            inc = parse_incremental_slots('/' + name)
            if slot is not None and slot >= chosen_slot:
                problem = f'full snapshot at slot {slot}, the validator could load it instead of {os.path.basename(chosen_path)}'
            elif inc is not None and inc[0] == chosen_slot and inc[1] >= chosen_inc_slot:
                problem = f'incremental snapshot at slot {inc[1]}, the validator could load it instead of the chosen one'
            else:
                continue
            if not move_aside(local_path, problem):
                return False
    return True


def verify_local_full():
    # The local full snapshot is used only if a node serves the same name (slot and hash) with the same size.
    # True: same size, False: different size (damaged or cut-off copy), None: no node answered.
    candidates = [n for n in json_data["rpc_nodes"] if incremental_only(n) or n.get("nothing_new")]
    for rpc_node in candidates[:3]:
        r = do_request(f'http://{rpc_node["snapshot_address"]}{FULL_LOCAL_SNAP_NAME}', method_='head', timeout_=3)
        if isinstance(r, str) or r.status_code != 200:
            continue
        remote_size = str(r.headers.get('content-length', ''))
        if not remote_size.isdigit():
            continue
        local_size = os.path.getsize(FULL_LOCAL_SNAP_PATH)
        if int(remote_size) == local_size:
            logger.info(f'Local full snapshot {FULL_LOCAL_SNAP_PATH} has the same size as on {rpc_node["snapshot_address"]} ({local_size} bytes)')
            return True
        logger.warning(f'Local full snapshot {FULL_LOCAL_SNAP_PATH} is {local_size} bytes, {rpc_node["snapshot_address"]} serves {remote_size} bytes')
        return False
    return None


def scan_local_archives():
    # Full snapshots the validator would see --> [(slot, path)], highest first.
    # Agave loads the highest full archive in the folder (or in 'remote') whatever is inside it, so an empty or
    # blacklisted archive with the same or a higher slot would be loaded instead of the one downloaded now:
    # such files are moved to IGNORED_DIR_NAME. Returns None if a file could not be moved.
    full_snapshots = []
    for folder in (SNAPSHOT_PATH, f'{SNAPSHOT_PATH}/remote'):
        if not os.path.isdir(folder):
            continue
        for name in sorted(os.listdir(folder)):
            local_path = f'{folder}/{name}'
            full_slot = parse_full_slot('/' + name)
            if (full_slot is None and parse_incremental_slots('/' + name) is None) or not os.path.isfile(local_path):
                continue
            problem = 'empty' if os.path.getsize(local_path) == 0 else 'blacklisted' if is_blacklisted(name) else None
            if problem:
                if not move_aside(local_path, problem):
                    return None
                continue
            if full_slot is not None:
                full_snapshots.append((full_slot, local_path))
    return sorted(full_snapshots, reverse=True)


def incremental_only(rpc_node: dict) -> bool:
    # True if the node offers just an incremental snapshot on top of the local full snapshot
    files = rpc_node["files_to_download"]
    return len(files) == 1 and 'incremental' in str(files[0])


def download(url: str):
    fname = url[url.rfind('/'):].replace("/", "")
    temp_fname = f'{SNAPSHOT_PATH}/tmp-{os.getpid()}-{fname}'
    # try:
    #     resp = requests.get(url, stream=True)
    #     total = int(resp.headers.get('content-length', 0))
    #     with open(temp_fname, 'wb') as file, tqdm(
    #         desc=fname,
    #         total=total,
    #         unit='iB',
    #         unit_scale=True,
    #         unit_divisor=1024,
    #     ) as bar:
    #         for data in resp.iter_content(chunk_size=1024):
    #             size = file.write(data)
    #             bar.update(size)

    #     logger.info(f'Rename the downloaded file {temp_fname} --> {fname}')
    #     os.rename(temp_fname, f'{SNAPSHOT_PATH}/{fname}')

    # except (ReadTimeout, ConnectTimeout, HTTPError, Timeout, ConnectionError) as downlErr:
    #     logger.error(f'Exception in download() func\n {downlErr}')

    run_timeout = MAX_DOWNLOAD_TIME_SEC if MAX_DOWNLOAD_TIME_SEC > 0 else None
    try:
        # dirty trick with wget. Details here - https://github.com/c29r3/solana-snapshot-finder/issues/11
        if MAX_DOWNLOAD_SPEED_MB is not None:
            process = subprocess.run([wget_path, '--progress=dot:giga', f'--limit-rate={MAX_DOWNLOAD_SPEED_MB}M', *WGET_LIMITS,
                                      '--trust-server-names', url, f'-O{temp_fname}'],
              stdout=subprocess.PIPE,
              universal_newlines=True, timeout=run_timeout)
        else:
            process = subprocess.run([wget_path, '--progress=dot:giga', *WGET_LIMITS, '--trust-server-names', url, f'-O{temp_fname}'],
              stdout=subprocess.PIPE,
              universal_newlines=True, timeout=run_timeout)

        if process.returncode != 0:
            # wget failed (connection dropped, server error, ...): never keep a partial archive
            logger.error(f'wget failed with exit code {process.returncode} for {url} --> removing {temp_fname}')
            if os.path.exists(temp_fname):
                os.remove(temp_fname)
            return False

        logger.info(f'Rename the downloaded file {temp_fname} --> {fname}')
        os.rename(temp_fname, f'{SNAPSHOT_PATH}/{fname}')
        return True

    except subprocess.TimeoutExpired:
        logger.error(f'Download of {url} took longer than --max_download_time {args.max_download_time} min --> aborted, removing {temp_fname}')
        if os.path.exists(temp_fname):
            os.remove(temp_fname)
        return False

    except Exception as unknwErr:
        logger.error(f'Exception in download() func. Make sure wget is installed\n{unknwErr}')
        if os.path.exists(temp_fname):
            os.remove(temp_fname)
        return False


def main_worker():
    try:
        global FULL_LOCAL_SNAP_SLOT, FULL_LOCAL_SNAP_NAME, FULL_LOCAL_SNAP_PATH
        global DISCARDED_BY_ARCHIVE_TYPE, DISCARDED_BY_LATENCY, DISCARDED_BY_SLOT, DISCARDED_BY_VERSION
        global DISCARDED_BY_UNKNW_ERR, DISCARDED_BY_TIMEOUT, DISCARDED_BY_PAIR, DISCARDED_BY_BLACKLIST
        # a node that failed in a previous attempt (slow, dropped connection) gets another chance
        unsuitable_servers.clear()
        rpc_nodes = list(set(get_all_rpc_ips()))
        if len(rpc_nodes) == 0:
            logger.error('The list of RPC nodes is empty')
            return 1
        logger.info(f'RPC servers in total: {len(rpc_nodes)} | Current slot number: {current_slot}\n')

        # Search for full local snapshots.
        # If such a snapshot is found, the script tries to download only an incremental snapshot on top of it,
        # but only after a node has confirmed the same name (slot and hash) and the same size.
        FULL_LOCAL_SNAP_SLOT, FULL_LOCAL_SNAP_NAME, FULL_LOCAL_SNAP_PATH = 0, None, None
        FULL_LOCAL_SNAPSHOTS = scan_local_archives()
        if FULL_LOCAL_SNAPSHOTS is None:
            return 1
        if len(FULL_LOCAL_SNAPSHOTS) > 0:
            FULL_LOCAL_SNAP_SLOT, FULL_LOCAL_SNAP_PATH = FULL_LOCAL_SNAPSHOTS[0]
            FULL_LOCAL_SNAP_NAME = '/' + os.path.basename(FULL_LOCAL_SNAP_PATH)
            logger.info(f'Found full local snapshot {FULL_LOCAL_SNAP_PATH} | {FULL_LOCAL_SNAP_SLOT=}')

        else:
            logger.info(f'Can\'t find any full local snapshots in this path {SNAPSHOT_PATH} --> the search will be carried out on full snapshots')

        # a second pass is made only if the local full snapshot turned out to be unusable
        for scan_pass in (1, 2):
            # every pass builds its list from scratch against the fresh current slot
            json_data["rpc_nodes"] = []
            DISCARDED_BY_ARCHIVE_TYPE = DISCARDED_BY_LATENCY = DISCARDED_BY_SLOT = DISCARDED_BY_VERSION = 0
            DISCARDED_BY_UNKNW_ERR = DISCARDED_BY_TIMEOUT = DISCARDED_BY_PAIR = DISCARDED_BY_BLACKLIST = 0
            global pbar
            pbar = tqdm(total=len(rpc_nodes))
            print(f'Searching information about snapshots on all found RPCs')
            pool = ThreadPool(max(1, min(THREADS_COUNT, len(rpc_nodes))))
            pool.map(get_snapshot_slot, rpc_nodes)
            pool.close()
            pool.join()
            # close the progress bar explicitly: on Python 3.13 its destructor crashed the interpreter at exit
            pbar.close()
            logger.info(f'Found suitable RPCs: {len(json_data["rpc_nodes"])}')
            logger.info(f'The following information shows for what reason and how many RPCs were skipped.'
            f'Timeout most probably mean, that node RPC port does not respond (port is closed)\n'
            f'{DISCARDED_BY_ARCHIVE_TYPE=} | {DISCARDED_BY_LATENCY=} |'
            f' {DISCARDED_BY_SLOT=} | {DISCARDED_BY_PAIR=} | {DISCARDED_BY_BLACKLIST=} | {DISCARDED_BY_VERSION=} | {DISCARDED_BY_TIMEOUT=} | {DISCARDED_BY_UNKNW_ERR=}')

            if FULL_LOCAL_SNAP_NAME is None or not any(incremental_only(n) or n.get("nothing_new") for n in json_data["rpc_nodes"]):
                break
            local_ok = verify_local_full()
            if local_ok:
                break
            if local_ok is False:
                if not move_aside(FULL_LOCAL_SNAP_PATH, 'size differs from the same archive on the node: damaged or cut off'):
                    return 1
            else:
                logger.warning(f'No node confirmed the size of {FULL_LOCAL_SNAP_PATH} --> it is not used')
            FULL_LOCAL_SNAP_SLOT, FULL_LOCAL_SNAP_NAME, FULL_LOCAL_SNAP_PATH = 0, None, None
            logger.info('Searching again without the local full snapshot')

        if len(json_data["rpc_nodes"]) == 0:
            logger.info(f'No snapshot nodes were found matching the given parameters: {args.max_snapshot_age=}')
            return 1

        # sort list of rpc node by SORT_ORDER (latency)
        # nodes whose incremental snapshot fits the local full snapshot come first: only the incremental file is downloaded
        # nodes that offer only the full snapshot already on disk come last
        rpc_nodes_sorted = sorted(json_data["rpc_nodes"], key=lambda k: (k.get("nothing_new", False), not incremental_only(k), k[SORT_ORDER]))

        json_data.update({
            "last_update_at": time.time(),
            "last_update_slot": current_slot,
            "total_rpc_nodes": len(rpc_nodes),
            "rpc_nodes_with_actual_snapshot": len(json_data["rpc_nodes"]),
            "rpc_nodes": rpc_nodes_sorted
        })

        with open(f'{SNAPSHOT_PATH}/snapshot.json', "w") as result_f:
            json.dump(json_data, result_f, indent=2)
        logger.info(f'All data is saved to json file - {SNAPSHOT_PATH}/snapshot.json')

        best_snapshot_node = {}
        num_of_rpc_to_check = 15
        # The local full snapshot that was checked against a node (same name and size). It stays the answer for
        # "nothing new" even if a full snapshot of another node is downloaded below and its incremental then fails.
        local_full_path = FULL_LOCAL_SNAP_PATH
        # full snapshots that are complete on disk: the checked local one and the ones downloaded in this attempt
        fulls_on_disk = {FULL_LOCAL_SNAP_NAME} if FULL_LOCAL_SNAP_NAME else set()

        num_of_rpc_checked = 0

        rpc_nodes_inc_sorted = []
        logger.info("TRYING TO DOWNLOADING FILES")
        for i, rpc_node in enumerate(json_data["rpc_nodes"], start=1):
            if num_of_rpc_checked >= num_of_rpc_to_check:
                logger.info(f'The limit on the number of RPC nodes from'
                f' which we measure the speed has been reached {num_of_rpc_to_check=}\n')
                break

            # filter blacklisted snapshots
            if is_blacklisted(rpc_node["files_to_download"]):
                logger.info(f'{i}\\{len(json_data["rpc_nodes"])} BLACKLISTED --> {rpc_node}')
                continue

            if rpc_node.get("nothing_new"):
                # every node with a newer snapshot has been tried: the local full snapshot is the newest that fits
                logger.info(f'No newer snapshot found. The local full snapshot {local_full_path} fits the parameters'
                            f' (offered by {rpc_node["snapshot_address"]}) --> nothing to download')
                return 0 if keep_only_chosen_full(local_full_path) else 1

            logger.info(f'{i}\\{len(json_data["rpc_nodes"])} checking the speed {rpc_node}')
            if rpc_node["snapshot_address"] in unsuitable_servers:
                logger.info(f'Rpc node already in unsuitable list --> skip {rpc_node["snapshot_address"]}')
                continue

            num_of_rpc_checked += 1
            # measure on the file that will actually be downloaded first
            measure_path = '/incremental-snapshot.tar.bz2' if incremental_only(rpc_node) else '/snapshot.tar.bz2'
            down_speed_bytes, measure_finished = measure_speed(url=rpc_node["snapshot_address"], measure_time=SPEED_MEASURE_TIME_SEC, request_path=measure_path)
            down_speed_mb = convert_size(down_speed_bytes)
            if measure_finished:
                logger.info(f'The whole {measure_path} arrived during the speed test ({down_speed_mb}/s) --> suitable')
            if down_speed_bytes < MIN_DOWNLOAD_SPEED_MB * 1e6 and not measure_finished:
                logger.info(f'Too slow: {rpc_node=} {down_speed_mb=}')
                unsuitable_servers.add(rpc_node["snapshot_address"])
                continue

            else:
                logger.info(f'Suitable snapshot server found: {rpc_node=} {down_speed_mb=}')
                all_downloaded = True
                chosen_inc = None
                for path in reversed(rpc_node["files_to_download"]):
                    # do not download the full snapshot if exactly this archive (slot and hash) is already on disk and checked
                    if str(path).startswith("/snapshot-") and path in fulls_on_disk:
                        continue


                    if 'incremental' in path:
                        # the node may have a newer incremental snapshot by now; take it only if it has the same base.
                        # With --slot the checked snapshot is downloaded as is.
                        best_snapshot_node = f'http://{rpc_node["snapshot_address"]}{path}'
                        checked_base, checked_slot = parse_incremental_slots(path)
                        if SPECIFIC_SLOT == 0:
                            r = do_request(f'http://{rpc_node["snapshot_address"]}/incremental-snapshot.tar.bz2', method_='head', timeout_=2)
                            if not isinstance(r, str) and 'location' in r.headers and r.headers["location"] != path:
                                if refreshed_incremental_ok(r.headers["location"], checked_base, checked_slot):
                                    best_snapshot_node = f'http://{rpc_node["snapshot_address"]}{r.headers["location"]}'
                                else:
                                    logger.info(f'Incremental snapshot {r.headers["location"]} did not pass the checks, keeping {path}')

                    else:
                        best_snapshot_node = f'http://{rpc_node["snapshot_address"]}{path}'
                    logger.info(f'Downloading {best_snapshot_node} snapshot to {SNAPSHOT_PATH}')
                    if not download(url=best_snapshot_node):
                        all_downloaded = False
                        break
                    if 'incremental' in path:
                        chosen_inc = f'{SNAPSHOT_PATH}/{best_snapshot_node[best_snapshot_node.rfind("/") + 1:]}'
                    # the full snapshot is now on disk: other nodes with the same base need only the incremental one
                    if str(path).startswith("/snapshot-"):
                        fulls_on_disk.add(path)

                if all_downloaded:
                    # the validator must load the full snapshot this node's files are built on:
                    # the node's own full snapshot, or the checked local one for an incremental-only node
                    node_full = [f for f in rpc_node["files_to_download"] if str(f).startswith("/snapshot-")]
                    chosen_full = f'{SNAPSHOT_PATH}{node_full[0]}' if node_full else local_full_path
                    return 0 if keep_only_chosen_full(chosen_full, chosen_inc) else 1

                logger.error(f'Download from {rpc_node["snapshot_address"]} failed --> trying the next node')
                unsuitable_servers.add(rpc_node["snapshot_address"])

        if local_full_path and any(n.get("nothing_new") and not is_blacklisted(n["files_to_download"]) for n in json_data["rpc_nodes"]):
            logger.info(f'No newer snapshot could be downloaded. The local full snapshot {local_full_path}'
                        f' fits the parameters --> nothing to download')
            return 0 if keep_only_chosen_full(local_full_path) else 1

        logger.error(f'No snapshot was downloaded with the given parameters: {args.min_download_speed=}'
              f'\nTry restarting the script with --with_private_rpc'
              f' RETRY #{NUM_OF_ATTEMPTS}\\{NUM_OF_MAX_ATTEMPTS}')
        return 1


    except KeyboardInterrupt:
        sys.exit('\nKeyboardInterrupt - ctrl + c')

    except Exception:
        logger.exception('Unexpected error in main_worker()')
        return 1


logger.info("Version: 0.4.6")
logger.info("https://github.com/nodtechee/solana-snapshotfinder (based on https://github.com/c29r3/solana-snapshot-finder)\n\n")
logger.info(f'{RPC=}\n'
      f'{MAX_SNAPSHOT_AGE_IN_SLOTS=}\n'
      f'{MIN_DOWNLOAD_SPEED_MB=}\n'
      f'{MAX_DOWNLOAD_SPEED_MB=}\n'
      f'{SNAPSHOT_PATH=}\n'
      f'{THREADS_COUNT=}\n'
      f'{NUM_OF_MAX_ATTEMPTS=}\n'
      f'{WITH_PRIVATE_RPC=}\n'
      f'{SORT_ORDER=}\n'
      f'{MAX_DOWNLOAD_TIME_SEC=}')

wget_path = shutil.which("wget")

if wget_path is None:
    logger.error("The wget utility was not found in the system, it is required")
    sys.exit(1)

json_data = ({"last_update_at": 0.0,
              "last_update_slot": 0,
              "total_rpc_nodes": 0,
              "rpc_nodes_with_actual_snapshot": 0,
              "rpc_nodes": []
              })


while NUM_OF_ATTEMPTS <= NUM_OF_MAX_ATTEMPTS:
    if SPECIFIC_SLOT != 0 and type(SPECIFIC_SLOT) is int:
        current_slot = SPECIFIC_SLOT
        MAX_SNAPSHOT_AGE_IN_SLOTS = 0
    else:
        current_slot = get_current_slot()
    logger.info(f'Attempt number: {NUM_OF_ATTEMPTS}. Total attempts: {NUM_OF_MAX_ATTEMPTS}')

    if current_slot is None:
        logger.error('Can\'t get the current slot from the RPC')
        worker_result = 1
    else:
        worker_result = main_worker()

    if worker_result == 0:
        logger.info("Done")
        sys.exit(0)

    if NUM_OF_ATTEMPTS >= NUM_OF_MAX_ATTEMPTS:
        logger.error(f'Could not find a suitable snapshot after {NUM_OF_MAX_ATTEMPTS} attempts --> exit with code 1')
        sys.exit(1)

    NUM_OF_ATTEMPTS += 1
    if not WITH_PRIVATE_RPC:
        logger.info("Now trying with flag --with_private_rpc")
        WITH_PRIVATE_RPC = True

    logger.info(f"Sleeping {SLEEP_BEFORE_RETRY} seconds before next try")
    time.sleep(SLEEP_BEFORE_RETRY)
