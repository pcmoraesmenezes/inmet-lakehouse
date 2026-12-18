"""Error of each generation forecast, always over the same hours for all of them."""
import pandas as pd


def mean_error(frame: pd.DataFrame, forecasts: list[str]) -> pd.DataFrame:
    """Mean absolute error in MW and the share that the summed error is of the summed generation."""
    common = frame.dropna(subset=["target", *forecasts])
    error_list = {name: (common[name] - common.target).abs() for name in forecasts}
    return pd.DataFrame([{"previsao": name, "error_mw": round(error.mean(), 2),
                          "error_over_generated_pct": round(100 * error.sum() / common.target.sum(), 1),
                          "hours": len(common)} for name, error in error_list.items()])
