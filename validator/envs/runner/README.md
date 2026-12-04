# Validator runner

Runner is a helper container that launches all the necessary services for a validator to run.

## Usage

1. Get a linux host, recommended:
   1. 16GB RAM
   2. 4x2.3GHz CPU
   3. 60GB SSD (heavy iops/throughput expected, e.g. AWS EBS GP2 doesn't perform well,
   **GP3 is good**)
   4. (No GPU is used by validators)
2. install `docker` and `docker-compose`, e.g. `apt-get install -y docker.io docker-compose`
   (has been tested on docker `24.0.5` and docker-compose `1.29.2`).
3. choose a directory on your host to save two text files, e.g `/home/josephus/compute_horde_validator`, contents
   coming in following points
4. save the following contents as `docker-compose.yml`, e.g. `/home/josephus/compute_horde_validator/docker-compose.yml`

```
version: '3.7'

services:
    
  validator-runner:
    image: backenddevelopersltd/compute-horde-validator-runner:v0-latest
    restart: unless-stopped
    volumes:
      - /var/run/docker.sock:/var/run/docker.sock
      - "$HOME/.bittensor/wallets:/root/.bittensor/wallets"
      - ./.env:/root/validator/.env
    labels:
      - "com.centurylinklabs.watchtower.enable=true"

  watchtower:
    image: nickfedor/watchtower:1.23.2@sha256:62fb91130ddb493f869cad7e198fa260dd16c5da293ed092cbd5d8781566f7a6
    restart: unless-stopped
    volumes:
      - /var/run/docker.sock:/var/run/docker.sock
    command: --interval 60 --cleanup --label-enable

```

5. save the following contents as `.env`, e.g. `/home/josephus/compute_horde_validator/.env` (read the comments,
   they contain hints as to what values to give to these variables):

```
# generate one for yourself, e.g. `python3 -c 'import random; import string; print("".join(random.SystemRandom().choice(string.ascii_letters + string.digits) for _ in range(50)))'`
SECRET_KEY=
# password for user "admin"
# generate one for yourself, e.g. `python3 -c 'import random; import string; print("".join(random.SystemRandom().choice(string.ascii_letters + string.digits) for _ in range(16)))'`
DEFAULT_ADMIN_PASSWORD=
# generate one for yourself, e.g. `python3 -c 'import random; import string; print("".join(random.SystemRandom().choice(string.ascii_letters + string.digits) for _ in range(15)))'`
POSTGRES_PASSWORD=
# don't change POSTGRES_PASSWORD after you start your validator for the first time (but you have generate it before that)
BITTENSOR_NETUID=12
# network specification has the same syntax as `btcli --subtensor.network ... `
# so you can use "finney", "test", "186.12.13.150:9944" etc. but if you want to use a subtensor run on the same host,
# then due to docker networking, use the example provided below
BITTENSOR_NETWORK=172.17.0.1:9944
BITTENSOR_WALLET_NAME=validator
BITTENSOR_WALLET_HOTKEY_NAME=default
HOST_WALLET_DIR=/home/josephus/.bittensor/wallets
FACILITATOR_URI=wss://facilitator.computehorde.io/ws/v0/
# optional: authentication token for the Pylon service (defaults to "validator_token")
PYLON_IDENTITY_TOKEN=validator_token
# optional: token for Pylon metrics endpoint (defaults to "validator_metrics_token")
PYLON_METRICS_TOKEN=validator_metrics_token
```

Validator support admin panel that binds to 127.0.0.1:80. If you want to change default port add set it in `.env`, e.g.
```
HTTP_PORT=8080
```

6. run `docker-compose up -d` in the directory containing your `docker-compose.yml`, 
   e.g. `/home/josephus/compute_horde_validator/`
7. done. complete.

## Updating config

If you make any changes to `.env`, be it changing values, adding new ones or removing them, you need to stop all 
services and star them again:

```
docker-compose down
docker-compose up -d
```

you may see an error like:

```
ERROR: error while removing network: network ... has active endpoints
```
it is inconsequential, and we will remove it soon.

## Admin panel

Your validator exposes an admin panel that allows you to check its health. For security purposes, it is only accessible
at 127.0.0.1, so to access it, assuming you have SSH access to that machine do: 
`ssh -L 8000:127.0.0.1:80 user@validator_machine`. After that you can access the panel on your local (the machine 
on which you ran `ssh ...`) machine at `http://127.0.0.1:8000`. Important! the `80` in `ssh ...` will be different 
if you set `HTTP_PORT`. If you don't, then 80 is the default. To log in you need to set up an admin password, either 
in .env or manually.

## Creating an admin user manually (not using DEFAULT_ADMIN_PASSWORD in .env)

Run `docker-compose exec validator-runner docker-compose exec app python manage.py createsuperuser` and follow 
the instructions.


## How it works

The `backenddevelopersltd/compute-horde-validator-runner` docker image contains a `docker-compose.yml` file with all the necessary services to run a validator. 
A `watchtower` container that will automatically apply updates for containers.

```
backenddevelopersltd/compute-horde-validator-runner
|__postgres
|__redis
|__pylon
|__worker
|__...
|__watchtower
```

The `watchtower` container may update:
1) core services in `docker-compose.yml` (like `worker`), and
2) `backenddevelopersltd/compute-horde-validator-runner` container itself, which will automatically update ALL the other containers.

The `pylon` service handles wallet operations and blockchain interactions (e.g., committing manifests, fetching validators).
See the [Pylon documentation](https://github.com/backend-developers-ltd/bittensor-pylon) for more details.
