"""Figure style for workstream D: the same settings and colours as the Part 1 figures
(notebooks/01_dataset_analysis.ipynb), so all report figures look alike."""

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

BLUE, ORANGE, AQUA, YELLOW = "#2a78d6", "#eb6834", "#1baf7a", "#eda100"
GREY = "#8a8984"
CLASS_COLOR = {"bullet": BLUE, "blitz": ORANGE, "rapid": AQUA, "classical": YELLOW}


def apply_style() -> None:
    """Matplotlib settings of the Part 1 figures."""
    plt.rcParams.update({
        "figure.dpi": 110, "savefig.dpi": 200, "savefig.bbox": "tight",
        "font.size": 11, "axes.titlesize": 13, "axes.titleweight": "bold", "axes.labelsize": 11,
        "axes.spines.top": False, "axes.spines.right": False, "axes.edgecolor": GREY,
        "axes.grid": True, "grid.color": "#e6e5e0", "grid.linewidth": 0.8, "axes.axisbelow": True,
        "legend.frameon": False,
    })
