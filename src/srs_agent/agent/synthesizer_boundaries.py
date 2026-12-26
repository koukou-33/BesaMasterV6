"""Synthesizer 观测边界与小样本去重汇总辅助模块（独立拆分以严守 synthesizer_post.py <= 2,500 行红线）。"""

from __future__ import annotations

from collections.abc import Sequence
import re
from typing import Any

from ..schemas import VerifiedClaim

_WINDOW_TAG_RE = re.compile(
    r"(?:W_ref|W_anom|(?:[01]\d|2[0-3]):[0-5]\d:[0-5]\d(?:\.\d{1,3})?\s*[~\-至到]\s*(?:[01]\d|2[0-3]):[0-5]\d:[0-5]\d(?:\.\d{1,3})?)",
    re.IGNORECASE,
)

# 严禁在小样本边界中泄露被排除/低样本 CRNTI / 用户字面 ID（V-76 Breakpoint 5）
_CRNTI_PRIVACY_GUARD_RE = re.compile(
    r"(?:(?<![A-Za-z0-9_])(?:crnti|ue_crnti|user_crnti|ue)(?![A-Za-z0-9_])|用户|(?<![A-Za-z0-9_])\d{4,7}(?![A-Za-z0-9_]))",
    re.IGNORECASE,
)

_SUBGROUP_DIM_TAG_RE = re.compile(
    r"(?<![A-Za-z0-9_])(?P<dim>symIdx|ueSymPos|bwpId|BWP|resourceId|cell_key|slot_in_frame|ktcIdx)\s*[=:：]\s*(?P<val>(?:\d+_)?\d{1,6})(?![A-Za-z0-9_])",
    re.IGNORECASE,
)

_SUBGROUP_BRACKET_RE = re.compile(r"\[([^\[\]]{1,32})\]")

_OUT_OF_TABLE_HW_UE_RE = re.compile(
    r"(?:终端没电|没电|低电量|电量不足|关通道|终端(?:硬件|射频)?故障|终端损坏|手机(?:没电|硬件故障)|"
    r"硬件(?:故障|损坏)|(?<![A-Za-z0-9_])(?:MARP|RRU|AAU)(?![A-Za-z0-9_])|射频前端|"
    r"前级(?:硬件|恶化|异常|损坏|故障))",
    re.IGNORECASE,
)


def _extract_safe_subgroup_label(claim: VerifiedClaim) -> tuple[str, str] | None:
    """提取非 CRNTI、去匿名化安全的子分组语义键与展示名，返回 `(norm_key, display_label)` 或 `None`。"""
    sig = f"{claim.metric_path or ''} {claim.claim_text or ''}"
    m_win = _WINDOW_TAG_RE.search(sig)
    if m_win:
        w_lbl = re.sub(r"\s+", "", m_win.group(0))
        return (f"win|{w_lbl.lower()}", f"窗口 `{w_lbl}` 内")

    dim_parts: list[str] = []
    seen_dims: set[str] = set()
    for md in _SUBGROUP_DIM_TAG_RE.finditer(sig):
        d_raw = md.group("dim")
        d_norm = "bwpId" if d_raw.lower() == "bwp" else d_raw
        val = md.group("val")
        pair = f"{d_norm}={val}"
        if pair.lower() not in seen_dims:
            seen_dims.add(pair.lower())
            dim_parts.append(pair)
            if len(dim_parts) >= 2:
                break
    if dim_parts:
        lbl = ", ".join(dim_parts)
        return (f"sub|{lbl.lower()}", f"子分组 `{lbl}` 内")

    for mb in _SUBGROUP_BRACKET_RE.finditer(str(claim.claim_text or "")):
        raw_b = mb.group(1).strip()
        if not raw_b:
            continue
        if re.search(r"\b(?:WHERE|HAVING|LIMIT)\b", raw_b, re.IGNORECASE):
            continue
        if _CRNTI_PRIVACY_GUARD_RE.search(raw_b):
            continue
        norm_b = re.sub(r"\s+", " ", raw_b)
        return (f"sub|{norm_b.lower()}", f"子分组 `{norm_b}` 内")

    return None


def build_aggregated_small_sample_boundaries(
    claims: Sequence[VerifiedClaim],
    *,
    excluded_low_sample_groups: Sequence[dict[str, Any]] | None = None,
    max_group_notices: int = 5,
) -> list[str]:
    """V-78: 按规范化窗口/子分组语义键跨产物去重聚合小样本边界，区分局部子分组 N<10 与总样本 N>=10，且绝不泄露 CRNTI 字面 ID。"""
    out: list[str] = []
    has_large_total = any(
        isinstance(c.sample_size, int) and not isinstance(c.sample_size, bool) and c.sample_size >= 10
        for c in claims
    )
    grouped: dict[str, tuple[str, list[int]]] = {}
    for c in claims:
        if isinstance(c.sample_size, int) and not isinstance(c.sample_size, bool) and 0 < c.sample_size < 10:
            sub_info = _extract_safe_subgroup_label(c)
            if sub_info is not None:
                gkey, disp = sub_info
            else:
                gkey = "scope|default"
                disp = "部分子分组内" if has_large_total else "当前统计窗/分组内"
            grouped.setdefault(gkey, (disp, []))[1].append(int(c.sample_size))

    items = list(grouped.items())
    for _, (disp, ns) in items[:max_group_notices]:
        min_n, cnt = min(ns), len(ns)
        scope_note = "；仅针对该子分组，总样本 N>=10 仍具统计代表性" if has_large_total else ""
        if cnt == 1:
            out.append(
                f"小样本风险提示：{disp}存在 1 项小样本指标（有效样本量 N={min_n} < 10{scope_note}），结论仅供参考，严禁过度归因。"
            )
        else:
            out.append(
                f"小样本风险汇总：{disp}共有 {cnt} 项指标有效样本量 N<10（最小 N={min_n}{scope_note}），已合并提示，相关明细均仅作参考，严禁过度归因。"
            )

    if len(items) > max_group_notices:
        rem = items[max_group_notices:]
        out.append(
            f"小样本风险汇总：另有 {len(rem)} 个分析窗/分组共 {sum(len(ns) for _, (_, ns) in rem)} 项小样本指标"
            f"（最小 N={min(min(ns) for _, (_, ns) in rem)}）已自动折叠汇总，仅作参考。"
        )

    for grp in excluded_low_sample_groups or []:
        ex_cnt = int(grp.get("excluded_count") or 0) if isinstance(grp, dict) else 0
        if ex_cnt <= 0:
            continue
        min_n_val = grp.get("min_n")
        out.append(
            f"低样本/阈值过滤边界：另有 {ex_cnt} 个低样本分组（最小 N={min_n_val}）未纳入阈值统计。"
            if isinstance(min_n_val, int) and not isinstance(min_n_val, bool) and min_n_val > 0
            else f"低样本/阈值过滤边界：另有 {ex_cnt} 个未满足门槛或排名限制的分组未纳入阈值统计。"
        )
    return list(dict.fromkeys(out))


def detect_missing_layer_boundary_note(
    question: str,
    mounted_sources: Sequence[str] | None,
) -> str | None:
    """生成跨层缺源或表外硬件/UE 内部假设（终端没电/硬件故障/MARP/RRU/终端故障）的确定性观测边界说明。"""
    q = str(question or "").strip()
    if not q:
        return None
    src_set = {str(s).strip().lower() for s in (mounted_sources or []) if str(s).strip()}
    notes: list[str] = []
    if src_set:
        has_l1 = "l1_srs" in src_set
        has_l2 = "l2_537" in src_set
        if has_l2 and not has_l1:
            if re.search(
                r"(?:L1|SRS|usrRsrp|RSRP|srsUeNiDb|底噪|NI|preSinr|bfgain|instBfSinrGain|taValue|kFactor|cheReliaRho)",
                q,
                re.IGNORECASE,
            ):
                notes.append(
                    "观测边界：当前仅挂载 L2 537 调度数据，未挂载 L1 SRS 数据，无法直接观测或核实终端上行 RSRP、底噪 NI 等 L1 物理层指标。"
                )
        if has_l1 and not has_l2:
            if re.search(
                r"(?:L2|537|BLER|HARQ|NACK|tb0SchMcs|allocRbNum|下行吞吐|调度误码|频谱效率)",
                q,
                re.IGNORECASE,
            ):
                notes.append(
                    "观测边界：当前仅挂载 L1 SRS 数据，未挂载 L2 537 调度数据，无法直接观测或核实下行 BLER、HARQ 或吞吐等 L2 调度层指标。"
                )

    if _OUT_OF_TABLE_HW_UE_RE.search(q):
        notes.append(
            "观测边界：终端电量/终端内部状态及基站射频前级（MARP/RRU 硬件状态）不在当前挂载的空口日志数据表内，"
            "无法直接观测或核实，仅能依据表内实测指标提供佐证，严禁越界定论；如需确证，需联动终端侧日志或网管/前级硬件告警进一步排查。"
        )

    return " ".join(notes) if notes else None
