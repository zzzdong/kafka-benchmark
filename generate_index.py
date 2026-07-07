#!/usr/bin/env python3
"""
生成 GitHub Pages 版本报告索引首页

用法:
    python3 generate_index.py [--docs-dir DIR]

扫描 docs/ 目录下所有版本报告，生成索引首页 index.html
"""

import argparse
import json
import os
import re
from datetime import datetime
from pathlib import Path


def parse_version_dir(dirname):
    """从目录名解析版本和日期
    支持格式: 0.4.0_20260707, v1.2.3_20260707, 0.4.0-rc1_20260707
    """
    m = re.match(r"^v?(\d+\.\d+\.\d+[a-zA-Z0-9\-]*)_(\d{8})$", dirname)
    if not m:
        return None
    version = m.group(1)
    date_str = m.group(2)
    try:
        date = datetime.strptime(date_str, "%Y%m%d")
    except ValueError:
        return None
    return {"version": version, "date": date, "dir": dirname}


def load_summary(docs_dir, version_dir):
    """加载版本的 summary.json"""
    summary_path = os.path.join(docs_dir, version_dir, "summary.json")
    if not os.path.exists(summary_path):
        return None
    try:
        with open(summary_path) as f:
            return json.load(f)
    except Exception:
        return None


def extract_key_metrics(summary):
    """从汇总数据中提取关键指标用于卡片展示"""
    if not summary:
        return {}

    assign_results = [r for r in summary if r.get("mode") == "assign"]
    group_results = [r for r in summary if r.get("mode") == "group"]

    def avg_diff(results):
        if not results:
            return 0
        return sum(r.get("rate_diff_pct", 0) for r in results) / len(results)

    return {
        "scenario_count": len(summary),
        "avg_assign_diff": round(avg_diff(assign_results), 1),
        "avg_group_diff": round(avg_diff(group_results), 1),
        "max_diff": round(max((r.get("rate_diff_pct", 0) for r in summary), default=0), 1),
    }


def generate_index_html(docs_dir):
    """生成索引首页 HTML"""
    versions = []
    if os.path.isdir(docs_dir):
        for entry in os.listdir(docs_dir):
            full_path = os.path.join(docs_dir, entry)
            if not os.path.isdir(full_path):
                continue
            info = parse_version_dir(entry)
            if not info:
                continue
            summary = load_summary(docs_dir, entry)
            metrics = extract_key_metrics(summary)
            info["metrics"] = metrics
            info["has_html"] = os.path.exists(os.path.join(full_path, "index.html"))
            info["has_md"] = os.path.exists(os.path.join(full_path, "report.md"))
            versions.append(info)

    versions.sort(key=lambda v: v["date"], reverse=True)

    if not versions:
        version_cards_html = '<div style="text-align:center; padding:60px 20px; color:#94a3b8;">暂无版本报告</div>'
        latest_version = None
    else:
        latest_version = versions[0]

        cards = []
        for v in versions:
            metrics = v["metrics"]
            date_fmt = v["date"].strftime("%Y-%m-%d")
            badge = '<span class="badge badge-latest">最新</span>' if v == versions[0] else ""
            max_diff = metrics.get("max_diff", 0)
            avg_assign = metrics.get("avg_assign_diff", 0)
            avg_group = metrics.get("avg_group_diff", 0)

            card = f"""
            <a class="version-card" href="{v['dir']}/index.html">
                <div class="card-header">
                    <h3>v{v['version']}</h3>
                    {badge}
                </div>
                <div class="card-date">{date_fmt}</div>
                <div class="card-metrics">
                    <div class="metric">
                        <div class="metric-value">{avg_assign:+.1f}%</div>
                        <div class="metric-label">Assign 平均提升</div>
                    </div>
                    <div class="metric">
                        <div class="metric-value">{avg_group:+.1f}%</div>
                        <div class="metric-label">Group 平均提升</div>
                    </div>
                    <div class="metric">
                        <div class="metric-value">{max_diff:+.1f}%</div>
                        <div class="metric-label">最大提升</div>
                    </div>
                </div>
                <div class="card-footer">
                    <span>查看报告 →</span>
                </div>
            </a>
            """
            cards.append(card)
        version_cards_html = "\n".join(cards)

    html = f"""<!DOCTYPE html>
<html lang="zh-CN">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>Kafka Benchmark - 版本报告</title>
    <style>
        * {{ margin: 0; padding: 0; box-sizing: border-box; }}
        body {{
            font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif;
            background: #f8fafc;
            color: #1e293b;
            line-height: 1.6;
        }}
        .container {{
            max-width: 1100px;
            margin: 0 auto;
            padding: 48px 24px;
        }}
        header {{
            text-align: center;
            margin-bottom: 48px;
        }}
        header h1 {{
            font-size: 2.25rem;
            font-weight: 700;
            color: #0f172a;
            margin-bottom: 12px;
        }}
        header p {{
            color: #64748b;
            font-size: 1rem;
        }}
        .hero {{
            background: linear-gradient(135deg, #1e40af 0%, #0f766e 100%);
            color: white;
            border-radius: 16px;
            padding: 40px;
            margin-bottom: 40px;
            display: grid;
            grid-template-columns: 2fr 1fr;
            gap: 24px;
            align-items: center;
        }}
        .hero h2 {{
            font-size: 1.5rem;
            margin-bottom: 8px;
            font-weight: 600;
        }}
        .hero p {{
            opacity: 0.9;
            font-size: 0.95rem;
        }}
        .hero-btn {{
            display: inline-block;
            background: white;
            color: #0f766e;
            padding: 12px 28px;
            border-radius: 8px;
            font-weight: 600;
            text-decoration: none;
            transition: transform 0.2s;
            justify-self: end;
        }}
        .hero-btn:hover {{
            transform: translateY(-2px);
        }}
        .section-title {{
            font-size: 1.25rem;
            font-weight: 600;
            color: #0f172a;
            margin-bottom: 20px;
            padding-bottom: 12px;
            border-bottom: 2px solid #e2e8f0;
        }}
        .versions-grid {{
            display: grid;
            grid-template-columns: repeat(auto-fill, minmax(320px, 1fr));
            gap: 20px;
            margin-bottom: 48px;
        }}
        .version-card {{
            background: white;
            border-radius: 12px;
            padding: 24px;
            box-shadow: 0 1px 3px rgba(0,0,0,0.1);
            border: 1px solid #e2e8f0;
            text-decoration: none;
            color: inherit;
            transition: all 0.2s ease;
            display: block;
        }}
        .version-card:hover {{
            transform: translateY(-4px);
            box-shadow: 0 8px 25px rgba(0,0,0,0.1);
            border-color: #cbd5e1;
        }}
        .card-header {{
            display: flex;
            justify-content: space-between;
            align-items: center;
            margin-bottom: 4px;
        }}
        .card-header h3 {{
            font-size: 1.25rem;
            font-weight: 700;
            color: #0f172a;
        }}
        .badge {{
            display: inline-block;
            padding: 2px 10px;
            border-radius: 9999px;
            font-size: 0.75rem;
            font-weight: 600;
        }}
        .badge-latest {{
            background: #dcfce7;
            color: #166534;
        }}
        .card-date {{
            color: #94a3b8;
            font-size: 0.875rem;
            margin-bottom: 16px;
        }}
        .card-metrics {{
            display: grid;
            grid-template-columns: repeat(3, 1fr);
            gap: 8px;
            margin-bottom: 16px;
        }}
        .metric {{
            text-align: center;
            padding: 8px 4px;
            background: #f8fafc;
            border-radius: 8px;
        }}
        .metric-value {{
            font-size: 0.95rem;
            font-weight: 700;
            color: #059669;
        }}
        .metric-label {{
            font-size: 0.7rem;
            color: #64748b;
            margin-top: 2px;
        }}
        .card-footer {{
            text-align: right;
            color: #0f766e;
            font-weight: 600;
            font-size: 0.9rem;
        }}
        .info-grid {{
            display: grid;
            grid-template-columns: repeat(auto-fit, minmax(260px, 1fr));
            gap: 20px;
            margin-bottom: 48px;
        }}
        .info-card {{
            background: white;
            border-radius: 12px;
            padding: 24px;
            border: 1px solid #e2e8f0;
        }}
        .info-card h4 {{
            font-size: 1rem;
            font-weight: 600;
            color: #1e40af;
            margin-bottom: 8px;
        }}
        .info-card p {{
            font-size: 0.9rem;
            color: #475569;
        }}
        footer {{
            text-align: center;
            padding-top: 24px;
            border-top: 1px solid #e2e8f0;
            color: #94a3b8;
            font-size: 0.85rem;
        }}
        @media (max-width: 640px) {{
            .hero {{
                grid-template-columns: 1fr;
                text-align: center;
            }}
            .hero-btn {{
                justify-self: center;
            }}
        }}
    </style>
</head>
<body>
    <div class="container">
        <header>
            <h1>📊 Kafka Benchmark</h1>
            <p>rdkafka vs kafka_client · 版本性能对比报告</p>
        </header>
"""

    if latest_version:
        latest_date = latest_version["date"].strftime("%Y-%m-%d")
        html += f"""
        <div class="hero">
            <div>
                <h2>最新版本：v{latest_version['version']}</h2>
                <p>发布于 {latest_date} · 共 {latest_version['metrics'].get('scenario_count', 0)} 个测试场景</p>
            </div>
            <a href="{latest_version['dir']}/index.html" class="hero-btn">查看最新报告 →</a>
        </div>
"""

    html += f"""
        <div class="section-title">📦 所有版本</div>
        <div class="versions-grid">
            {version_cards_html}
        </div>

        <div class="section-title">ℹ️ 关于</div>
        <div class="info-grid">
            <div class="info-card">
                <h4>测试内容</h4>
                <p>对比 rdkafka 和 kafka_client 在不同消息大小、不同消费模式下的性能表现。</p>
            </div>
            <div class="info-card">
                <h4>测试场景</h4>
                <p>10B / 1KB / 10KB 三种消息大小，Assign / Group 两种消费模式。</p>
            </div>
            <div class="info-card">
                <h4>验证机制</h4>
                <p>消息计数校验 + 序列连续性检查 + 无重复确认，确保数据完整性。</p>
            </div>
        </div>

        <footer>
            <p>Kafka Benchmark Reports · Generated {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}</p>
        </footer>
    </div>
</body>
</html>
"""
    return html


def main():
    parser = argparse.ArgumentParser(description="生成 GitHub Pages 版本索引首页")
    parser.add_argument("--docs-dir", default="docs", help="报告根目录 (默认: docs)")
    args = parser.parse_args()

    docs_dir = args.docs_dir
    if not os.path.isabs(docs_dir):
        docs_dir = os.path.abspath(docs_dir)

    print(f"扫描目录: {docs_dir}")

    html = generate_index_html(docs_dir)
    index_path = os.path.join(docs_dir, "index.html")
    with open(index_path, "w") as f:
        f.write(html)

    versions = []
    if os.path.isdir(docs_dir):
        for entry in os.listdir(docs_dir):
            full_path = os.path.join(docs_dir, entry)
            if os.path.isdir(full_path) and entry != "assets":
                versions.append(entry)

    print(f"✓ 索引页已生成: {index_path}")
    print(f"✓ 发现 {len(versions)} 个版本报告")
    for v in sorted(versions, reverse=True):
        print(f"  - {v}")


if __name__ == "__main__":
    main()
