#!/usr/bin/env bash
# Print the hardware and software a run used: host CPU and memory, the Docker
# VM's share, the kind node's capacity, and component versions.
set -uo pipefail
ctx="${SY_KUBE_CONTEXT:-kind-signalyard}"
echo "captured_at: $(date -u +%Y-%m-%dT%H:%M:%SZ)"
if [[ "$(uname)" == Darwin ]]; then
  echo "host_model: $(sysctl -n hw.model)"
  echo "host_cpu: $(sysctl -n machdep.cpu.brand_string)"
  echo "host_cores: $(sysctl -n hw.ncpu) ($(sysctl -n hw.perflevel0.physicalcpu 2>/dev/null || echo ?) performance, $(sysctl -n hw.perflevel1.physicalcpu 2>/dev/null || echo ?) efficiency)"
  echo "host_memory_gib: $(( $(sysctl -n hw.memsize) / 1073741824 ))"
  echo "host_os: macOS $(sw_vers -productVersion)"
else
  echo "host_cpu: $(grep -m1 'model name' /proc/cpuinfo | cut -d: -f2- | sed 's/^ //')"
  echo "host_cores: $(nproc)"
  echo "host_memory_gib: $(awk '/MemTotal/ {printf "%.1f", $2/1048576}' /proc/meminfo)"
  echo "host_os: $(uname -sr)"
fi
mem=$(docker info --format '{{.MemTotal}}')
echo "docker_vm: $(docker info --format '{{.OperatingSystem}}, {{.NCPU}} CPUs'), $(awk -v b="$mem" 'BEGIN {printf "%.2f", b/1073741824}') GiB, kernel $(docker info --format '{{.KernelVersion}}')"
echo "docker_version: $(docker version --format '{{.Server.Version}}')"
echo "kind_version: $(kind version 2>/dev/null)"
echo "kubernetes_nodes:"
kubectl --context "$ctx" get nodes -o jsonpath='{range .items[*]}  - {.metadata.name}: cpu={.status.capacity.cpu} memory={.status.capacity.memory} kubelet={.status.nodeInfo.kubeletVersion}{"\n"}{end}'
echo "images:"
kubectl --context "$ctx" -n "${SY_NAMESPACE:-signalyard}" get pods -o jsonpath='{range .items[*]}{range .spec.containers[*]}  - {.image}{"\n"}{end}{end}' | sort -u
echo "docker_vm_containers (name cpu mem, one sample):"
docker stats --no-stream --format '  - {{.Name}} {{.CPUPerc}} {{.MemUsage}}' | sort
