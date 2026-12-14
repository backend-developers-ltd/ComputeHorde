# Miner runner

Runner is a helper container that launches all the necessary services for a miner to run.

## Usage

Only tested on Ubuntu. Running requires installing nvidia drivers (this will change in a near release).

Ensure docker is installed on your instance:

```bash
apt-get install -y docker.io docker-compose
```

Install nvidia drivers. For example, on ubuntu:

1. follow https://docs.nvidia.com/datacenter/tesla/tesla-installation-notes/index.html#ubuntu-lts
2. follow https://docs.nvidia.com/datacenter/cloud-native/container-toolkit/latest/install-guide.html#installation
3. follow https://docs.nvidia.com/datacenter/cloud-native/container-toolkit/latest/install-guide.html#configuring-docker

To test that all the drivers are working properly, run the following command:

```
docker run --runtime=nvidia --gpus all backenddevelopersltd/compute-horde-job:v0-latest --runtime 600 --restore-disable --attack-mode 3 --workload-profile 3 --optimized-kernel-enable --hash-type 1410 --hex-salt -1 ?l?d?u --outfile-format 2 --quiet 5726c17704f709432e2c7d816b8b3fc3236263c4cf7383267bf13bea22e91a85:55507f1971ff79d5 ?1?1?1?1?1?1
```


If everything works fine, you should see `mQNJTt` and nothing else in stdout (some warnings in stderr) 
are negligible.

The HTTP service and Celery worker share `~/.cache/horde/miner`. Cached HTTP inputs live in
`inputs/` and completed job outputs live in `outputs/`. Every five minutes, cleanup removes
expired entries and evicts entries closest to expiry until their combined size fits
`MINER_CACHE_MAX_BYTES` (20 GiB by default). The executor's local input budget is separate.

Non-streaming jobs with the same execution specification, input identities and output
selection can reuse results across users. An HTTP input's cache key, or its entire URL
when no key is set, must change when the input changes. Set `MINER_JOB_CACHE_TTL_SECONDS`
to control how long results live after completion (default 14400 seconds, or four hours).
Replays and input TTLs do not extend that lifetime.

Put your miner configuration into `.env` file (see [.env.template](.env.template) for reference)

Copy this to `docker-compose.yml`:

```
version: '3.7'

services:

  miner-runner:
    image: backenddevelopersltd/compute-horde-miner-runner:v0-latest
    restart: unless-stopped
    volumes:
      - /var/run/docker.sock:/var/run/docker.sock
      - "$HOME/.bittensor/wallets:/root/.bittensor/wallets"
      - ./.env:/root/.env
    labels:
      - "com.centurylinklabs.watchtower.enable=true"

  watchtower:
    image: nickfedor/watchtower:1.23.2@sha256:62fb91130ddb493f869cad7e198fa260dd16c5da293ed092cbd5d8781566f7a6
    restart: unless-stopped
    volumes:
      - /var/run/docker.sock:/var/run/docker.sock
    command: --interval 60 --cleanup --label-enable

```

With the `.env` and `docker-compose.yml` already in place, you can start the miner with `docker-compose up -d`.
Test if it is running properly with `docker-compose ps`.

## How it works

The `backenddevelopersltd/compute-horde-miner-runner` docker image contains a `docker-compose.yml` file with all the necessary services to run a miner.
A `watchtower` container will automatically apply updates for containers.

```
backenddevelopersltd/compute-horde-miner-runner
|__postgres
|__redis
|__pylon
|__app
|__worker
|__nginx
|__...
```

The `watchtower` container may update:
1) core services in `docker-compose.yml` (like `app` or `worker`), and
2) `backenddevelopersltd/compute-horde-miner-runner` container itself, which will automatically update ALL the other containers.

The `pylon` service handles wallet operations and blockchain interactions (e.g., committing manifests, fetching validators).
See the [Pylon documentation](https://github.com/backend-developers-ltd/bittensor-pylon) for more details.
