"""GPU names accepted by the CLI and their provider catalogue identifiers."""

from etude.errors import LauncherError
from etude.launch.commands import ProviderKind

# One model per provider. Where several variants exist, name the ordinary
# rental advertised for that model. --rent can specify the other variants.
_NAMES: dict[str, dict[ProviderKind, str]] = {
    "T4": {"vast": "Tesla T4", "ec2": "T4"},
    "L4": {"runpod": "NVIDIA L4", "vast": "L4", "ec2": "L4"},
    "A10": {"vast": "A10", "ec2": "A10G", "lambda": "A10 (24 GB PCIe)"},
    "3090": {"runpod": "NVIDIA GeForce RTX 3090", "vast": "RTX 3090", "lium": "RTX 3090"},
    "4090": {"runpod": "NVIDIA GeForce RTX 4090", "vast": "RTX 4090", "lium": "RTX 4090"},
    "5090": {"runpod": "NVIDIA GeForce RTX 5090", "vast": "RTX 5090", "lium": "RTX 5090"},
    "L40S": {"runpod": "NVIDIA L40S", "vast": "L40S", "lium": "L40S", "ec2": "L40S"},
    "A100": {
        "runpod": "NVIDIA A100-SXM4-80GB",
        "vast": "A100 SXM4",
        "lium": "A100-SXM4-80GB",
        "ec2": "A100",
        "lambda": "A100 (40 GB SXM4)",
    },
    "H100": {
        "runpod": "NVIDIA H100 80GB HBM3",
        "vast": "H100 SXM",
        "lium": "H100 80GB HBM3",
        "ec2": "H100",
        "lambda": "H100 (80 GB SXM5)",
    },
}


def canonical_gpu(name: str) -> str:
    canonical = "".join(name.upper().split()).replace("-", "").removeprefix("RTX")
    if canonical not in _NAMES:
        raise LauncherError(
            f"unknown GPU {name!r}; choose {', '.join(_NAMES)}\n"
            "fix: use --rent NAME for a provider's exact GPU model"
        )
    return canonical


def gpu_for(canonical: str, kind: ProviderKind) -> str | None:
    return _NAMES[canonical].get(kind)
