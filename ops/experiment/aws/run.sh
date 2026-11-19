#!/usr/bin/env bash
# One-command AWS campaign with the AWS CLI alone (no Terraform), run from the
# operator's shell or through bridge.sh:
#
#   ops/experiment/aws/run.sh                                   # 4 hosts x 8 slots, sizes 8 16 32
#   MODE=push HOSTS=8 SIZES="8 16 32 64" LOADERS=2 ops/experiment/aws/run.sh
#                                                               # ladder: raise writes/s per size until saturation
#   MODE=passes PASSES=3 RATES_PER_VNODE="1000 2500" SIZES=16 HOSTS=16 SLOTS=1 LOADERS=2 ops/experiment/aws/run.sh
#                                                               # fixed rates, repeated on fresh clusters (noise, REM-94)
#   MODE=dynamics HOSTS=2 SLOTS=4 TTL=60 ops/experiment/aws/run.sh
#                                                               # elasticity only: spike, splits, calm, folds, audit
#   ops/experiment/aws/run.sh destroy                           # remove anything a run left behind
#
# Everything is created for the run and tagged Project=indexus-experiment,
# Run=<run>: its own VPC, subnet, gateway, security group, IAM role, S3 bucket
# and instances. Never ops/deploy. Every id is recorded in .state/<run>.ids as it
# is created, and the run removes them on success, on error and on Ctrl-C.
# Every instance also terminates itself at a fixed deadline (TTL minutes).
# Results land in ops/experiment/results/<run>/. Works with macOS's bash 3.2.
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
ROOT="$(cd "$HERE/../../.." && pwd)"
REGION="${REGION:-eu-west-3}"
HOSTS="${HOSTS:-4}"
SLOTS="${SLOTS:-8}"
SIZES="${SIZES:-8 16 32}"
ITEMS="${ITEMS:-20000}"
TTL="${TTL:-120}"
MODE="${MODE:-all}"
NET="${NET:-h3}"
HOST_TYPE="${HOST_TYPE:-c6i.2xlarge}"
LOADER_TYPE="${LOADER_TYPE:-c6i.2xlarge}"
LOADERS="${LOADERS:-1}" # load machines, all synchronized on each step (LOAD-SYNC)
DATA_BYTES="${DATA_BYTES:-4294967296}"
WRITE_CAP="${WRITE_CAP:-0}" # writes/s per vnode (CAP-2): with it, a vnode scales up on its write demand
RUN="${RUN:-exp-$(date +%Y%m%d-%H%M%S)}"
RESULTS="$ROOT/ops/experiment/results/$RUN"
BIN="$HERE/.bin/$RUN" # one per run: campaigns may run side by side
STATE="$HERE/.state"
IDS="$STATE/$RUN.ids"
mkdir -p "$STATE"

cli() { aws --region "$REGION" --output text "$@"; }
note() { echo "$1=$2" >>"$IDS"; }
ids_of() { grep "^$1=" "$2" 2>/dev/null | cut -d= -f2- || true; }
tagspec() { echo "ResourceType=$1,Tags=[{Key=Project,Value=indexus-experiment},{Key=Run,Value=$RUN},{Key=Name,Value=$RUN-$2}]"; }
retry() { local n=0; until "$@"; do n=$((n + 1)); ((n < 12)) || return 1; sleep 5; done; }

# teardown IDS_FILE: delete what the file records, newest dependency first.
teardown() {
  local f=$1 x
  [[ -f $f ]] || return 0
  set +e # remove all that can be removed, report the rest
  echo "==> removing the resources of $(basename "$f" .ids)"
  local instances; instances=$(ids_of INSTANCE "$f" | tr '\n' ' ')
  if [[ -n ${instances// /} ]]; then
    cli ec2 terminate-instances --instance-ids $instances >/dev/null || true
    cli ec2 wait instance-terminated --instance-ids $instances || true
  fi
  for x in $(ids_of SG "$f"); do retry cli ec2 delete-security-group --group-id "$x" >/dev/null || echo "!! security group $x left" >&2; done
  for x in $(ids_of ASSOC "$f"); do cli ec2 disassociate-route-table --association-id "$x" >/dev/null || true; done
  for x in $(ids_of RTB "$f"); do cli ec2 delete-route-table --route-table-id "$x" >/dev/null || echo "!! route table $x left" >&2; done
  local vpc; vpc=$(ids_of VPC "$f" | head -1)
  for x in $(ids_of IGW "$f"); do
    [[ -n $vpc ]] && cli ec2 detach-internet-gateway --internet-gateway-id "$x" --vpc-id "$vpc" >/dev/null || true
    cli ec2 delete-internet-gateway --internet-gateway-id "$x" >/dev/null || echo "!! gateway $x left" >&2
  done
  for x in $(ids_of SUBNET "$f"); do retry cli ec2 delete-subnet --subnet-id "$x" >/dev/null || echo "!! subnet $x left" >&2; done
  [[ -n $vpc ]] && { cli ec2 delete-vpc --vpc-id "$vpc" >/dev/null || echo "!! vpc $vpc left" >&2; }
  for x in $(ids_of PROFILE "$f"); do
    cli iam remove-role-from-instance-profile --instance-profile-name "$x" --role-name "$x" >/dev/null 2>&1 || true
    cli iam delete-instance-profile --instance-profile-name "$x" >/dev/null || echo "!! instance profile $x left" >&2
  done
  for x in $(ids_of ROLE "$f"); do
    cli iam delete-role-policy --role-name "$x" --policy-name s3 >/dev/null 2>&1 || true
    cli iam delete-role --role-name "$x" >/dev/null || echo "!! role $x left" >&2
  done
  for x in $(ids_of BUCKET "$f"); do aws --region "$REGION" s3 rb "s3://$x" --force >/dev/null || echo "!! bucket $x left" >&2; done
  mv "$f" "$f.removed"
}

if [[ "${1:-}" == "destroy" ]]; then
  for f in "$STATE"/*.ids; do [[ -f $f ]] && teardown "$f"; done
  # Safety net: any experiment instance still alive, recorded or not.
  left=$(cli ec2 describe-instances --filters Name=tag:Project,Values=indexus-experiment Name=instance-state-name,Values=pending,running,stopping,stopped --query 'Reservations[].Instances[].InstanceId' | tr '\t\n' '  ')
  if [[ -n ${left// /} ]]; then echo "==> terminating stray instances: $left"; cli ec2 terminate-instances --instance-ids $left >/dev/null; fi
  echo "==> nothing left from experiment runs"
  exit 0
fi

largest=${SIZES##* }
if ((largest > HOSTS * SLOTS)); then
  echo "SIZES up to $largest need at least $largest slots; HOSTS x SLOTS = $((HOSTS * SLOTS))" >&2
  exit 2
fi

# render TEMPLATE OUT key=value...: the .tftpl syntax, ${key} and $${ for a literal ${.
render() {
  local tpl=$1 out=$2 kv k v script='s/\$\${/@@LITERAL@@{/g;'
  shift 2
  for kv in "$@"; do
    k=${kv%%=*}; v=${kv#*=}; v=${v//\\/\\\\}; v=${v//|/\\|}; v=${v//&/\\&}
    script="$script s|\${$k}|$v|g;"
  done
  sed -e "$script" -e 's/@@LITERAL@@{/${/g' "$tpl" >"$out"
}

cleanup() { trap - EXIT INT TERM; teardown "$IDS"; }
trap cleanup EXIT
trap 'exit 130' INT TERM

# The tree under test, recorded with the results (REM-94).
mkdir -p "$RESULTS"
{
  echo "commit=$(git -C "$ROOT" rev-parse HEAD)"
  echo "diff_sha256=$(git -C "$ROOT" diff HEAD -- . ':!ops/agent' | shasum -a 256 | cut -d' ' -f1)"
  echo "hosts=$HOSTS host_type=$HOST_TYPE slots=$SLOTS loaders=$LOADERS loader_type=$LOADER_TYPE sizes=$SIZES mode=$MODE net=$NET region=$REGION"
  env | grep -E '^(PUSH_START|STEP_SECONDS|PCT|PASSES|RATES_PER_VNODE|SAMPLE|STEP_RATE|STEP_RAMP|STEP_PLATEAU|STEP_PASSES|QUIET_MAX)=' || true
} >"$RESULTS/tree.txt"
echo "==> building linux/amd64 binaries"
rm -rf "$BIN" && mkdir -p "$BIN/elastic"
trap 'rm -rf "$BIN"; cleanup' EXIT
for cmd in node issuer provisioner experiment; do
  (cd "$ROOT" && GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go build -trimpath -ldflags "-s -w" -o "$BIN/$cmd" "./cmd/$cmd")
done
# NET=h3 (default): the node from the quic/ module, HTTP/3 between nodes
# (NET-1). NET=tcp: the production node, HTTPS over TCP. The loader is the
# core build either way and reaches nodes over TCP.
if [[ $NET == h3 ]]; then
  (cd "$ROOT/quic" && GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go build -trimpath -ldflags "-s -w" -o "$BIN/node" ./cmd/node)
fi
cp "$ROOT"/ops/experiment/elastic/*.sh "$BIN/elastic/"
# Nodes run TLS under a throwaway CA for this run only (HTTP/3 with NET=h3).
(cd "$ROOT" && go run ./cmd/experiment ca -dir "$BIN/ca")

echo "==> $RUN: $HOSTS x $HOST_TYPE ($SLOTS slots each) + $LOADERS x $LOADER_TYPE, sizes $SIZES, mode $MODE, net $NET, region $REGION"
bucket="indexus-$RUN-$(date +%s)"
if [[ $REGION == us-east-1 ]]; then
  cli s3api create-bucket --bucket "$bucket" >/dev/null
else
  cli s3api create-bucket --bucket "$bucket" --create-bucket-configuration "LocationConstraint=$REGION" >/dev/null
fi
note BUCKET "$bucket"
aws --region "$REGION" s3 cp "$BIN" "s3://$bucket/bin/" --recursive --only-show-errors
aws --region "$REGION" s3 cp "$HERE/scenarios.sh" "s3://$bucket/plan/scenarios.sh" --only-show-errors
# Plan parameters the load machine exports before scenarios.sh (REM-94).
# Quoted: RATES_PER_VNODE holds spaces, and the loader sources this file.
env | grep -E '^(PUSH_START|STEP_SECONDS|PCT|PASSES|RATES_PER_VNODE|SAMPLE|STEP_RATE|STEP_RAMP|STEP_PLATEAU|STEP_PASSES|QUIET_MAX)=' | sed "s/=\(.*\)/='\1'/" >"$BIN/plan.env" || true
aws --region "$REGION" s3 cp "$BIN/plan.env" "s3://$bucket/plan/env" --only-show-errors

# Network: one public subnet; members reach each other on any port, nothing
# reaches them from outside.
vpc=$(cli ec2 create-vpc --cidr-block 10.77.0.0/16 --tag-specifications "$(tagspec vpc vpc)" --query Vpc.VpcId); note VPC "$vpc"
cli ec2 modify-vpc-attribute --vpc-id "$vpc" --enable-dns-hostnames '{"Value":true}'
igw=$(cli ec2 create-internet-gateway --tag-specifications "$(tagspec internet-gateway igw)" --query InternetGateway.InternetGatewayId); note IGW "$igw"
cli ec2 attach-internet-gateway --internet-gateway-id "$igw" --vpc-id "$vpc"
az=$(cli ec2 describe-availability-zones --filters Name=state,Values=available --query 'AvailabilityZones[0].ZoneName')
subnet=$(cli ec2 create-subnet --vpc-id "$vpc" --cidr-block 10.77.1.0/24 --availability-zone "$az" --tag-specifications "$(tagspec subnet subnet)" --query Subnet.SubnetId); note SUBNET "$subnet"
cli ec2 modify-subnet-attribute --subnet-id "$subnet" --map-public-ip-on-launch
rtb=$(cli ec2 create-route-table --vpc-id "$vpc" --tag-specifications "$(tagspec route-table rtb)" --query RouteTable.RouteTableId); note RTB "$rtb"
cli ec2 create-route --route-table-id "$rtb" --destination-cidr-block 0.0.0.0/0 --gateway-id "$igw" >/dev/null
assoc=$(cli ec2 associate-route-table --route-table-id "$rtb" --subnet-id "$subnet" --query AssociationId); note ASSOC "$assoc"
sg=$(cli ec2 create-security-group --group-name "$RUN" --description "indexus experiment $RUN: members only" --vpc-id "$vpc" --tag-specifications "$(tagspec security-group sg)" --query GroupId); note SG "$sg"
cli ec2 authorize-security-group-ingress --group-id "$sg" --ip-permissions "IpProtocol=-1,UserIdGroupPairs=[{GroupId=$sg}]" >/dev/null

# Instances may read the binaries and write results in this run's bucket only.
cli iam create-role --role-name "$RUN" --tags Key=Project,Value=indexus-experiment Key=Run,Value="$RUN" \
  --assume-role-policy-document '{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":"ec2.amazonaws.com"},"Action":"sts:AssumeRole"}]}' >/dev/null
note ROLE "$RUN"
cli iam put-role-policy --role-name "$RUN" --policy-name s3 --policy-document \
  "{\"Version\":\"2012-10-17\",\"Statement\":[{\"Effect\":\"Allow\",\"Action\":[\"s3:GetObject\",\"s3:PutObject\",\"s3:ListBucket\"],\"Resource\":[\"arn:aws:s3:::$bucket\",\"arn:aws:s3:::$bucket/*\"]}]}"
cli iam create-instance-profile --instance-profile-name "$RUN" >/dev/null
note PROFILE "$RUN"
cli iam add-role-to-instance-profile --instance-profile-name "$RUN" --role-name "$RUN"

ami=$(cli ssm get-parameter --name /aws/service/ami-amazon-linux-latest/al2023-ami-kernel-default-x86_64 --query Parameter.Value)
work=$(mktemp -d)
common=(bucket="$bucket" region="$REGION" ttl="$TTL" slots="$SLOTS" total_slots="$((HOSTS * SLOTS))" data_bytes="$DATA_BYTES" write_cap="${WRITE_CAP:-0}" items="$ITEMS")

# launch NAME TYPE USERDATA -> prints the private IP; the profile can take a
# few seconds to become usable after creation, hence the retry.
launch() {
  local name=$1 type=$2 userdata=$3 out n=0
  until out=$(cli ec2 run-instances --image-id "$ami" --instance-type "$type" --subnet-id "$subnet" \
    --security-group-ids "$sg" --iam-instance-profile "Name=$RUN" --instance-initiated-shutdown-behavior terminate \
    --user-data "file://$userdata" --count 1 --tag-specifications "$(tagspec instance "$name")" \
    --block-device-mappings "DeviceName=/dev/xvda,Ebs={VolumeSize=40,VolumeType=gp3,Iops=${EBS_IOPS:-3000},Throughput=${EBS_THROUGHPUT:-125},DeleteOnTermination=true}" \
    --query 'Instances[0].[InstanceId,PrivateIpAddress]' 2>"$work/err"); do
    n=$((n + 1))
    if ((n >= 12)) || ! grep -q "Invalid IAM Instance Profile\|iamInstanceProfile" "$work/err"; then cat "$work/err" >&2; return 1; fi
    sleep 5
  done
  note INSTANCE "${out%%[[:space:]]*}"
  echo "${out##*[[:space:]]}"
}

render "$HERE/host.sh.tftpl" "$work/h0.sh" "${common[@]}" index=0 host0=""
ip0=$(launch h0 "$HOST_TYPE" "$work/h0.sh")
ips="$ip0"
i=1
while ((i < HOSTS)); do
  render "$HERE/host.sh.tftpl" "$work/h$i.sh" "${common[@]}" index="$i" host0="$ip0"
  ips="$ips $(launch "h$i" "$HOST_TYPE" "$work/h$i.sh")"
  i=$((i + 1))
done
load_ips=""
i=1
while ((i < LOADERS)); do
  render "$HERE/loadworker.sh.tftpl" "$work/lw$i.sh" "${common[@]}"
  load_ips="$load_ips $(launch "load$i" "$LOADER_TYPE" "$work/lw$i.sh")"
  i=$((i + 1))
done
render "$HERE/loader.sh.tftpl" "$work/loader.sh" "${common[@]}" sizes="$SIZES" items="$ITEMS" mode="$MODE" ips="$ips" load_ips="$load_ips"
launch loader "$LOADER_TYPE" "$work/loader.sh" >/dev/null
echo "==> $((HOSTS + LOADERS)) instances launched; campaign running on the load machine, progress every 60 s"

deadline=$(($(date +%s) + TTL * 60))
until aws --region "$REGION" s3 ls "s3://$bucket/results/DONE" >/dev/null 2>&1; do
  if (($(date +%s) > deadline)); then echo "!! no result before the TTL" >&2; break; fi
  aws --region "$REGION" s3 ls "s3://$bucket/results/" 2>/dev/null | awk '/PRE/{print "   done: " $2}' | tail -n 3 || true
  sleep 60
done
mkdir -p "$RESULTS"
aws --region "$REGION" s3 sync "s3://$bucket/results/" "$RESULTS/" --only-show-errors || true
cleanup

if command -v python3 >/dev/null; then
  echo "==> report"
  python3 "$ROOT/ops/experiment/report.py" "$RESULTS"/*/ | tee "$RESULTS/report.md" || true
fi
echo "results: $RESULTS"
