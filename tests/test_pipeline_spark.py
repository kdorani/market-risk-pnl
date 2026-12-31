"""End-to-end tests: run the whole Spark pipeline on the sample data.

Skipped automatically when Java is not available. Run only these with:  pytest -m spark
"""

from __future__ import annotations

import os
import shutil
from pathlib import Path

import pandas as pd
import pytest
import yaml

from pnl_engine.config import DEFAULT_CONFIG, PROJECT_ROOT
from pnl_engine.pipeline.quality import DataQualityError
from pnl_engine.pipeline.runner import run_engine

pytestmark = [
    pytest.mark.spark,
    pytest.mark.skipif(shutil.which("java") is None and not os.environ.get("JAVA_HOME"),
                       reason="Spark needs Java"),
]

GOLDEN = Path(__file__).parent / "golden" / "risk_measures_full_revaluation.csv"


def _config(tmp_path: Path, source_root: Path | None = None) -> Path:
    raw = yaml.safe_load(DEFAULT_CONFIG.read_text())
    raw["paths"] = {"warehouse_dir": str(tmp_path / "warehouse"), "output_dir": str(tmp_path / "output")}
    raw["spark"]["master"] = "local[2]"
    if source_root is not None:
        for system, spec in raw["sources"].items():
            spec["path"] = str(source_root / system.lower())
    path = tmp_path / "run_config.yaml"
    path.write_text(yaml.safe_dump(raw))
    return path


@pytest.fixture(scope="module")
def run(tmp_path_factory):
    tmp = tmp_path_factory.mktemp("run")
    return run_engine(_config(tmp), quiet=True), tmp


def test_all_quality_checks_and_vectors_pass(run):
    res, _ = run
    assert (res["dq_results"].status == "PASS").all()
    assert (res["vector_validation"].status == "PASS").all()
    assert (res["position_valuation"].status == "OK").all()


def test_reconciliation_flags_exactly_the_injected_break(run):
    recon = run[0]["sensitivity_reconciliation"]
    breaks = recon[recon.status != "PASS"]
    assert len(breaks) == 1
    b = breaks.iloc[0]
    assert (b.position_id, b.comparison, b.risk_factor, b.measure) == (
        "POS-0002", "FO_vs_ENGINE", "IR.USD.TSY.ZERO.1Y", "DELTA")


def test_methods_agree_with_full_revaluation_for_bonds(run):
    cmp = run[0]["method_comparison"]
    pos1 = cmp[(cmp.node == "POS-0001") & cmp.scenario_set.isin(["VAR_1D", "SVAR_1D"])]
    assert (pos1.var_rel_diff.abs() < 1e-3).all()
    assert (pos1.plat_style_zone == "GREEN").all()
    # POS-0003: Taylor on FRTB vertices carries the 7Y mapping error, grid/ladder do not
    pos3 = cmp[(cmp.node == "POS-0003") & (cmp.scenario_set == "VAR_1D")].set_index("method")
    assert pos3.loc["TAYLOR", "mean_abs_diff"] > 10 * pos3.loc["GRID", "mean_abs_diff"]


def test_frn_two_dimensional_grid_tracks_full_revaluation(run):
    cmp = run[0]["method_comparison"]
    frn = cmp[cmp.node.isin(["POS-0004", "POS-0005"]) & cmp.scenario_set.isin(["VAR_1D", "SVAR_1D"])]
    grid = frn[frn.method == "GRID"]
    assert (grid.var_rel_diff.abs() < 1e-3).all() and (grid.plat_style_zone == "GREEN").all()


def test_basis_stress_moves_only_sofr_positions(run):
    stress = run[0]["stress_results"]
    hyp = stress[(stress.scenario_id == "HYP_013") & (stress.level == "POSITION")].set_index("node")
    assert hyp.loc[["POS-0001", "POS-0002", "POS-0003"], "FULL_REVALUATION"].abs().max() < 1e-6
    assert hyp.loc["POS-0005", "FULL_REVALUATION"] < -10_000  # short SOFR coupons, Treasury discounting
    assert hyp.loc["POS-0006", "FULL_REVALUATION"] < 0  # receive fixed on SOFR loses when SOFR rises
    assert hyp.loc["POS-0007", "FULL_REVALUATION"] > 0  # pay fixed gains


def test_swaps_are_priced_and_grid_tracks_full_revaluation(run):
    val = run[0]["position_valuation"].set_index("position_id")
    swaps = val.loc[["POS-0006", "POS-0007", "POS-0008"]]
    assert (swaps.status == "OK").all()
    assert swaps.par_rate.between(0.02, 0.06).all() and swaps.loc["POS-0008", "accrued_interest"] == 0
    cmp = run[0]["method_comparison"]
    grid = cmp[cmp.node.isin(swaps.index) & (cmp.method == "GRID") & cmp.scenario_set.isin(["VAR_1D", "SVAR_1D"])]
    assert len(grid) == 6 and (grid.var_rel_diff.abs() < 2e-3).all()


def test_fx_forwards_three_dimensional_grid_and_fx_stresses(run):
    val = run[0]["position_valuation"].set_index("position_id")
    fx = val.loc[["POS-0009", "POS-0010"]]
    assert (fx.status == "OK").all() and (fx.accrued_interest == 0).all()
    assert fx.loc["POS-0009", "base_pv"] > 0  # bought EUR below today's market forward
    assert (fx.par_rate > 1.158).all()  # EUR at a forward premium (USD rates > EUR rates)
    cmp = run[0]["method_comparison"]
    rows = cmp[cmp.node.isin(fx.index) & cmp.scenario_set.isin(["VAR_1D", "SVAR_1D"])].set_index(["node", "scenario_set", "method"])
    grid = rows.xs("GRID", level="method")
    assert (grid.var_rel_diff.abs() < 1e-5).all()
    # spot x rate cross term: only the 3-D grid sees it, ladders and Taylor do not
    assert (grid.mean_abs_diff * 20 < rows.xs("LADDER", level="method").mean_abs_diff).all()
    stress = run[0]["stress_results"]
    pos = stress[stress.level == "POSITION"].set_index(["node", "scenario_id"])["FULL_REVALUATION"]
    assert pos.loc[("POS-0009", "HYP_014")] < -1_000_000 < 0 < pos.loc[("POS-0010", "HYP_014")]  # EURUSD -10%
    assert abs(pos.loc[("POS-0001", "HYP_014")]) < 1e-6  # bonds have no FX risk
    assert pos.loc[("POS-0009", "HYP_013")] > 0  # SOFR up: the USD amount paid at delivery is worth less
    recon = run[0]["sensitivity_reconciliation"]
    fx_recon = recon[recon.risk_factor.isin(["FX.EURUSD.SPOT", "FX|EUR|EURUSD|SPOT"])]
    assert len(fx_recon) == 6 and (fx_recon.status == "PASS").all()


def test_usdcad_forward_is_reported_in_usd_and_convex(run):
    val = run[0]["position_valuation"].set_index("position_id")
    assert val.loc["POS-0011", "status"] == "OK" and val.loc["POS-0011", "base_pv"] > 0
    assert val.loc["POS-0011", "par_rate"] < 1.395  # USD at a forward discount to CAD
    stress = run[0]["stress_results"]
    pos = stress[stress.level == "POSITION"].set_index(["node", "scenario_id"])
    hyp = pos.loc[("POS-0011", "HYP_017")]  # USDCAD +10%: short USD loses
    assert -720_000 < hyp.FULL_REVALUATION < -700_000  # N K DF_CAD / S x (1 - 1/1.1)
    # the PV is 1 / (1 + r) in the spot: second-order Taylor misses ~15k on a 10% move, the grid
    # (10% is one of its nodes) and the spot ladder are exact
    assert abs(hyp.TAYLOR - hyp.FULL_REVALUATION) > 10_000
    assert abs(hyp.GRID - hyp.FULL_REVALUATION) < 1 and abs(hyp.LADDER - hyp.FULL_REVALUATION) < 1
    recon = run[0]["sensitivity_reconciliation"]
    cad = recon[(recon.position_id == "POS-0011") & recon.risk_factor.str.contains("USDCAD")]
    assert len(cad) == 3 and (cad.status == "PASS").all()
    assert "FX|CAD|USDCAD|SPOT" in set(cad.risk_factor)  # FRTB bucket = the non-USD currency


def test_equities_priced_reconciled_and_cad_stock_has_cross_gamma(run):
    val = run[0]["position_valuation"].set_index("position_id")
    eq = val.loc[["POS-0012", "POS-0013", "POS-0014"]]
    assert (eq.status == "OK").all()
    assert eq.loc["POS-0012", "base_pv"] == pytest.approx(50_000 * 182.40)
    assert eq.loc["POS-0013", "base_pv"] == pytest.approx(-60_000 * 74.15)  # short
    assert eq.loc["POS-0014", "base_pv"] == pytest.approx(120_000 * 48.60 / 1.3950)  # CAD -> USD
    recon = run[0]["sensitivity_reconciliation"]
    r = recon[recon.position_id.isin(eq.index)]
    assert len(r) == 12 and (r.status == "PASS").all()  # 8 FO (delta + gamma per RF) + 4 FRTB
    assert "EQ|7|DEMO_ENERGY_CA|SPOT" in set(r.risk_factor)
    stress = run[0]["stress_results"]
    pos = stress[stress.level == "POSITION"].set_index(["node", "scenario_id"])
    crash = pos.loc[("POS-0012", "HYP_018")]  # -30%: beyond the +-20% grid, but the stock is linear
    assert crash.FULL_REVALUATION == pytest.approx(-0.30 * 50_000 * 182.40)
    assert crash.GRID == pytest.approx(crash.FULL_REVALUATION) and crash.TAYLOR == pytest.approx(crash.FULL_REVALUATION)
    joint = pos.loc[("POS-0014", "HYP_019")]  # stock -10%, USDCAD +5%: both on grid nodes
    assert joint.GRID == pytest.approx(joint.FULL_REVALUATION, abs=1e-6)
    assert abs(joint.TAYLOR - joint.FULL_REVALUATION) > 10_000  # diagonal Taylor misses the cross-gamma
    assert abs(joint.LADDER - joint.FULL_REVALUATION) > 10_000


def test_equity_options_priced_reconciled_and_grid_sees_vanna(run):
    val = run[0]["position_valuation"].set_index("position_id")
    opt = val.loc[["POS-0015", "POS-0016", "POS-0017", "POS-0018"]]
    assert (opt.status == "OK").all() and (opt.product_type == "EQUITY_OPTION").all()
    assert opt.loc["POS-0015", "base_pv"] > 0 > opt.loc["POS-0016", "base_pv"]  # long call, short put
    assert (opt.fixed_rate > 0).all() and (opt.par_rate > opt.fixed_rate * 0.8).all()  # strike vs forward
    recon = run[0]["sensitivity_reconciliation"]
    r = recon[recon.position_id.isin(opt.index)]
    assert (r.status == "PASS").all()
    assert "EQ|8|DEMO_TECH_US|0.5Y" in set(r.risk_factor)  # FRTB vega, converted with the implied vol
    assert "EQ.DEMO_TECH_US.VOL.1M" in set(r.risk_factor)  # FO vega of the 1-month call
    stress = run[0]["stress_results"]
    pos = stress[stress.level == "POSITION"].set_index(["node", "scenario_id"])
    crash = pos.loc[("POS-0015", "HYP_020")]  # stock -20%, vol +15 points: a corner of the 3-D grid
    assert crash.GRID == pytest.approx(crash.FULL_REVALUATION, abs=1e-6)
    # ladders and a diagonal Taylor add the two moves and miss the stock x vol cross term (vanna)
    assert abs(crash.LADDER - crash.FULL_REVALUATION) > 50_000
    assert abs(crash.TAYLOR - crash.FULL_REVALUATION) > 50_000
    vol_only = pos.loc[("POS-0015", "HYP_021")]  # vol +10 points: one risk dimension, ladder ~exact
    assert vol_only.LADDER == pytest.approx(vol_only.FULL_REVALUATION, rel=0.01)
    risk = run[0]["risk_measures"]
    v = risk[(risk.scenario_set == "VAR_1D") & (risk.node == "POS-0018")].set_index("method").var_1d
    assert v["TAYLOR"] > 1.05 * v["FULL_REVALUATION"]  # short gamma: Taylor overstates the loss
    assert abs(v["GRID"] / v["FULL_REVALUATION"] - 1) < 0.03


def test_portfolio_var_is_diversified(run):
    risk = run[0]["risk_measures"]
    fr = risk[(risk.method == "FULL_REVALUATION") & (risk.scenario_set == "VAR_1D")]
    assert fr[fr.level == "PORTFOLIO"].var_1d.iloc[0] < fr[fr.level == "POSITION"].var_1d.sum()


def test_regression_against_golden_risk_numbers(run):
    risk = run[0]["risk_measures"]
    got = risk[risk.method == "FULL_REVALUATION"][["level", "node", "scenario_set", "var_1d", "es_1d"]]
    if not GOLDEN.exists():  # first run: create the golden file, then review and commit it
        GOLDEN.parent.mkdir(exist_ok=True)
        got.to_csv(GOLDEN, index=False)
        pytest.skip("golden file created")
    exp = pd.read_csv(GOLDEN)
    merged = exp.merge(got, on=["level", "node", "scenario_set"], suffixes=("_exp", "_got"))
    assert len(merged) == len(exp)
    for col in ("var_1d", "es_1d"):
        assert merged[f"{col}_got"].to_numpy() == pytest.approx(merged[f"{col}_exp"].to_numpy(), rel=1e-6)


def test_step_outputs_written(run):
    _, tmp = run
    steps = sorted(p.name for p in (tmp / "output" / "steps").glob("*.csv"))
    assert any(n.startswith("01_") for n in steps) and any(n.startswith("11_") for n in steps)
    assert (tmp / "output" / "run_report.md").exists()
    assert (tmp / "output" / "run_metadata.json").exists()


def test_bad_reference_data_stops_the_run(tmp_path):
    src = tmp_path / "source"
    shutil.copytree(PROJECT_ROOT / "data" / "source", src)
    terms = pd.read_csv(src / "position_data" / "bond_terms.csv")
    terms.loc[0, "discount_curve_id"] = "USD_MISSING_CURVE"
    terms.to_csv(src / "position_data" / "bond_terms.csv", index=False)
    with pytest.raises(DataQualityError, match="discount_curve_exists"):
        run_engine(_config(tmp_path, source_root=src), quiet=True)
