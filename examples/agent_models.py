"""A minimal two-action model returning logits; a real loader may import Torch."""

import etude


class Network:
    def __init__(self, bias: float) -> None:
        self.bias = bias

    def __call__(self, inputs: list[object]) -> list[object]:
        return [[0.0, self.bias] for _ in inputs]


def load(checkpoint: etude.CheckpointRef) -> etude.ModelForward:
    return Network(float(checkpoint.path.read_text()))
