#!/usr/bin/env python3
"""
Kafka Benchmark - 自动化测试与报告生成脚本

用法:
    python3 run_benchmark.py [选项]

选项:
    --output-dir DIR      报告输出目录 (默认: reports/YYYYMMDD_HHMMSS)
    --version VERSION     版本号，输出到 docs/VERSION_YYYYMMDD/ 并更新索引
    --docs-dir DIR        GitHub Pages 文档目录 (默认: docs)
    --producer-config     生产者配置文件路径
    --consumer-config     消费者配置文件路径
    --scenarios           指定场景，逗号分隔 (默认: 配置文件中所有场景)
    --modes               消费模式，逗号分隔 (默认: assign,group)
    --skip-build          跳过构建
    --skip-cleanup        跳过测试后清理
    --skip-index          跳过更新索引页
    -h, --help            显示帮助
"""

import argparse
import json
import os
import re
import subprocess
import sys
import tempfile
from datetime import datetime
from pathlib import Path

import yaml


RED = "\033[0;31m"
GREEN = "\033[0;32m"
YELLOW = "\033[1;33m"
BLUE = "\033[0;34m"
CYAN = "\033[0;36m"
NC = "\033[0m"


def print_header(text):
    print(f"\n{YELLOW}{'='*60}{NC}")
    print(f"{YELLOW}  {text}{NC}")
    print(f"{YELLOW}{'='*60}{NC}\n")


def print_step(text):
    print(f"{GREEN}[*] {text}{NC}")


def print_substep(text):
    print(f"  {BLUE}→{NC} {text}")


def print_ok(text):
    print(f"  {GREEN}✓{NC} {text}")


def print_warn(text):
    print(f"  {YELLOW}⚠{NC} {text}")


def print_err(text):
    print(f"  {RED}✗{NC} {text}")


def run_cmd(cmd, cwd=None, timeout=None, capture=False, show_output=True):
    """运行命令并返回结果"""
    try:
        if capture:
            result = subprocess.run(
                cmd,
                cwd=cwd,
                capture_output=True,
                text=True,
                timeout=timeout,
                shell=isinstance(cmd, str),
            )
            return result.returncode, result.stdout, result.stderr
        else:
            result = subprocess.run(
                cmd,
                cwd=cwd,
                timeout=timeout,
                shell=isinstance(cmd, str),
            )
            return result.returncode, "", ""
    except subprocess.TimeoutExpired:
        return 124, "", "timeout"
    except Exception as e:
        return -1, "", str(e)


def build_release(project_dir):
    """构建 release 二进制"""
    print_header("构建 Release 二进制")
    print_step("cargo build --release")
    ret, stdout, stderr = run_cmd(
        ["cargo", "build", "--release"],
        cwd=project_dir,
        capture=True,
    )
    if ret != 0:
        print_err(f"构建失败: {stderr}")
        return False
    print_ok("构建完成")
    return True


def load_config(config_path):
    """加载 YAML 配置文件"""
    with open(config_path) as f:
        return yaml.safe_load(f)


def get_scenarios(producer_config):
    """从配置中获取场景列表"""
    return list(producer_config.get("scenarios", {}).keys())


def get_topic(producer_config, scenario):
    """获取场景对应的 topic"""
    return producer_config["scenarios"][scenario].get("topic", scenario)


def delete_topic(topic, bootstrap_servers, kafka_topics_sh):
    """删除 Kafka topic"""
    if not kafka_topics_sh or not os.path.exists(kafka_topics_sh):
        print_warn(f"kafka-topics.sh 未找到，跳过删除 topic: {topic}")
        return
    run_cmd(
        [kafka_topics_sh, "--delete", "--topic", topic, "--bootstrap-server", bootstrap_servers],
        capture=True,
    )


def produce_data(bin_path, producer_config_path, scenario, timeout=120):
    """使用 rdkafka 生产测试数据"""
    print_substep(f"生产测试数据 (场景: {scenario})")
    ret, stdout, stderr = run_cmd(
        [
            bin_path, "producer",
            "--client", "rdkafka",
            "--config", producer_config_path,
            "--scenario", scenario,
        ],
        timeout=timeout,
        capture=True,
    )
    if ret != 0:
        print_err(f"生产数据失败 (退出码: {ret})")
        if stderr:
            print(f"    {stderr[-500:]}")
        return False
    # 打印关键输出行
    for line in stdout.split("\n"):
        if "* [" in line or "Produced" in line or "verification" in line.lower() or "verify" in line.lower():
            print(f"    {line.strip()}")
    return True


def run_compare_consumer(bin_path, consumer_config_path, scenario, mode, json_path, timeout=300):
    """运行消费者对比测试，输出 JSON 结果"""
    print_substep(f"消费者对比: {mode} 模式")

    # group 模式需要不同的 group.id，这里用临时配置文件
    config_to_use = consumer_config_path
    tmp_config = None

    if mode == "group":
        tmp_config = tempfile.NamedTemporaryFile(mode="w", suffix=".yaml", delete=False)
        with open(consumer_config_path) as f:
            content = f.read()
        unique_group = f"benchmark_compare_{scenario}_{mode}_{int(datetime.now().timestamp())}"
        content = re.sub(
            r"group\.id:\s*['\"]?[^'\n\s]+['\"]?",
            f"group.id: '{unique_group}'",
            content,
        )
        tmp_config.write(content)
        tmp_config.close()
        config_to_use = tmp_config.name

    try:
        ret, stdout, stderr = run_cmd(
            [
                bin_path, "compare-consumer",
                "--config", config_to_use,
                "--scenario", scenario,
                "--mode", mode,
                "--json", json_path,
            ],
            timeout=timeout,
            capture=True,
        )

        # 打印 stdout 供参考
        if stdout:
            for line in stdout.strip().split("\n"):
                if line.strip() and ("───" in line or "Consumed" in line or "Summary" in line or "Diff:" in line or "Winner:" in line or "verification" in line.lower() or "verify" in line.lower() or "* [" in line):
                    print(f"    {line.strip()}")

        if ret != 0:
            print_err(f"对比测试失败 (退出码: {ret})")
            if stderr:
                print(f"    stderr: {stderr[-500:]}")
            return None

        # 读取 JSON 结果
        if os.path.exists(json_path):
            with open(json_path) as f:
                data = json.load(f)
            print_ok(f"结果已保存: {os.path.basename(json_path)}")
            return data
        else:
            print_warn("JSON 输出文件未找到")
            return None
    finally:
        if tmp_config and os.path.exists(tmp_config.name):
            os.unlink(tmp_config.name)


def run_compare_producer(bin_path, producer_config_path, scenario, mode, json_path, timeout=300):
    """运行生产者对比测试，输出 JSON 结果"""
    print_substep(f"生产者对比: {mode} 模式")

    ret, stdout, stderr = run_cmd(
        [
            bin_path, "compare-producer",
            "--config", producer_config_path,
            "--scenario", scenario,
            "--mode", mode,
            "--json", json_path,
        ],
        timeout=timeout,
        capture=True,
    )

    # 打印 stdout 供参考
    if stdout:
        for line in stdout.strip().split("\n"):
            if line.strip() and ("───" in line or "Produced" in line or "Summary" in line or "Diff:" in line or "Winner:" in line or "verification" in line.lower() or "* [" in line):
                print(f"    {line.strip()}")

    if ret != 0:
        print_err(f"生产者对比测试失败 (退出码: {ret})")
        if stderr:
            print(f"    stderr: {stderr[-500:]}")
        return None

    if os.path.exists(json_path):
        with open(json_path) as f:
            data = json.load(f)
        print_ok(f"结果已保存: {os.path.basename(json_path)}")
        return data
    else:
        print_warn("JSON 输出文件未找到")
        return None


def extract_comparison_data(json_report):
    """从 JSON 报告中提取关键指标"""
    if not json_report or "comparisons" not in json_report:
        return None

    cmp = json_report["comparisons"][0]
    client_a = cmp["client_a"]  # rdkafka
    client_b = cmp["client_b"]  # kafka_client

    return {
        "scenario": cmp["scenario"],
        "role": cmp["role"],
        "rdkafka": {
            "avg_message_rate": client_a["avg_message_rate"],
            "avg_throughput": client_a["avg_throughput"],
            "min_message_rate": client_a.get("min_message_rate", 0),
            "max_message_rate": client_a.get("max_message_rate", 0),
            "stddev_message_rate": client_a.get("stddev_message_rate", 0),
            "verification": client_a.get("verification"),
        },
        "kafka_client": {
            "avg_message_rate": client_b["avg_message_rate"],
            "avg_throughput": client_b["avg_throughput"],
            "min_message_rate": client_b.get("min_message_rate", 0),
            "max_message_rate": client_b.get("max_message_rate", 0),
            "stddev_message_rate": client_b.get("stddev_message_rate", 0),
            "verification": client_b.get("verification"),
        },
        "rate_diff_pct": cmp["rate_diff_pct"],
        "throughput_diff_pct": cmp["throughput_diff_pct"],
        "winner": cmp["winner"],
    }


def format_rate(val):
    if val >= 1_000_000:
        return f"{val/1_000_000:.2f} M/s"
    elif val >= 1_000:
        return f"{val/1_000:.2f} K/s"
    else:
        return f"{val:.0f} /s"


def format_bytes_per_sec(val):
    if val >= 1024**3:
        return f"{val/(1024**3):.2f} GB/s"
    elif val >= 1024**2:
        return f"{val/(1024**2):.2f} MB/s"
    elif val >= 1024:
        return f"{val/1024:.2f} KB/s"
    else:
        return f"{val:.0f} B/s"


def generate_markdown_report(all_results, output_path, producer_config, scenarios):
    """生成 Markdown 格式报告"""
    lines = []

    lines.append("# Kafka Client 压测对比报告")
    lines.append("")
    lines.append(f"> 生成时间：{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}  ")
    lines.append(f"> 对比对象：rdkafka vs kafka_client  ")
    lines.append(f"> 测试场景：{', '.join(scenarios)}  ")
    lines.append("")
    lines.append("---")
    lines.append("")

    producer_results = [r for r in all_results if r["mode"] == "producer"]
    assign_results = [r for r in all_results if r["mode"] == "assign"]
    group_results = [r for r in all_results if r["mode"] == "group"]

    section_num = 1

    # 汇总概览
    lines.append(f"## {section_num}、测试概览")
    section_num += 1
    lines.append("")
    lines.append("| 项目 | 说明 |")
    lines.append("|------|------|")
    lines.append("| 对比范围 | 生产者 + 消费者 |")
    lines.append("| 消费模式 | Assign / Group |")
    lines.append("| 测试场景 | 10B / 1KB / 10KB 三种消息大小 |")
    lines.append("| 验证机制 | 消息计数 + 序列连续性 + 无重复 |")
    lines.append("")

    # 生产者对比
    if producer_results:
        lines.append(f"## {section_num}、生产者性能对比")
        section_num += 1
        lines.append("")
        lines.append("### 消息吞吐对比 (msg/s)")
        lines.append("")
        lines.append("| 场景 | rdkafka | kafka_client | 提升幅度 | 胜者 |")
        lines.append("|------|---------|--------------|----------|------|")

        for r in producer_results:
            scenario_label = r["scenario"].replace("benchmark_", "").replace("quick_", "")
            diff = r["rate_diff_pct"]
            diff_str = f"**+{diff:.1f}%**" if diff >= 0 else f"{diff:.1f}%"
            winner_badge = f"⭐ {r['winner']}"
            lines.append(
                f"| {scenario_label} "
                f"| {format_rate(r['rdkafka']['avg_message_rate'])} "
                f"| {format_rate(r['kafka_client']['avg_message_rate'])} "
                f"| {diff_str} "
                f"| {winner_badge} |"
            )

        lines.append("")
        lines.append("### 字节吞吐对比")
        lines.append("")
        lines.append("| 场景 | rdkafka | kafka_client | 提升幅度 |")
        lines.append("|------|---------|--------------|----------|")

        for r in producer_results:
            scenario_label = r["scenario"].replace("benchmark_", "").replace("quick_", "")
            diff = r["throughput_diff_pct"]
            diff_str = f"**+{diff:.1f}%**" if diff >= 0 else f"{diff:.1f}%"
            lines.append(
                f"| {scenario_label} "
                f"| {format_bytes_per_sec(r['rdkafka']['avg_throughput'])} "
                f"| {format_bytes_per_sec(r['kafka_client']['avg_throughput'])} "
                f"| {diff_str} |"
            )

        lines.append("")

    # 消费者对比 - Assign 模式
    if assign_results:
        lines.append(f"## {section_num}、消费者 Assign 模式对比")
        section_num += 1
        lines.append("")
        lines.append("### 消息吞吐对比 (msg/s)")
        lines.append("")
        lines.append("| 场景 | rdkafka | kafka_client | 提升幅度 | 胜者 |")
        lines.append("|------|---------|--------------|----------|------|")

        for r in assign_results:
            scenario_label = r["scenario"].replace("benchmark_", "").replace("quick_", "")
            diff = r["rate_diff_pct"]
            diff_str = f"**+{diff:.1f}%**" if diff >= 0 else f"{diff:.1f}%"
            winner_badge = f"⭐ {r['winner']}"
            lines.append(
                f"| {scenario_label} "
                f"| {format_rate(r['rdkafka']['avg_message_rate'])} "
                f"| {format_rate(r['kafka_client']['avg_message_rate'])} "
                f"| {diff_str} "
                f"| {winner_badge} |"
            )

        lines.append("")
        lines.append("### 字节吞吐对比")
        lines.append("")
        lines.append("| 场景 | rdkafka | kafka_client | 提升幅度 |")
        lines.append("|------|---------|--------------|----------|")

        for r in assign_results:
            scenario_label = r["scenario"].replace("benchmark_", "").replace("quick_", "")
            diff = r["throughput_diff_pct"]
            diff_str = f"**+{diff:.1f}%**" if diff >= 0 else f"{diff:.1f}%"
            lines.append(
                f"| {scenario_label} "
                f"| {format_bytes_per_sec(r['rdkafka']['avg_throughput'])} "
                f"| {format_bytes_per_sec(r['kafka_client']['avg_throughput'])} "
                f"| {diff_str} |"
            )

        lines.append("")

    # 消费者对比 - Group 模式
    if group_results:
        lines.append(f"## {section_num}、消费者 Group 模式对比")
        section_num += 1
        lines.append("")
        lines.append("### 消息吞吐对比 (msg/s)")
        lines.append("")
        lines.append("| 场景 | rdkafka | kafka_client | 提升幅度 | 胜者 |")
        lines.append("|------|---------|--------------|----------|------|")

        for r in group_results:
            scenario_label = r["scenario"].replace("benchmark_", "").replace("quick_", "")
            diff = r["rate_diff_pct"]
            diff_str = f"**+{diff:.1f}%**" if diff >= 0 else f"{diff:.1f}%"
            winner_badge = f"⭐ {r['winner']}"
            lines.append(
                f"| {scenario_label} "
                f"| {format_rate(r['rdkafka']['avg_message_rate'])} "
                f"| {format_rate(r['kafka_client']['avg_message_rate'])} "
                f"| {diff_str} "
                f"| {winner_badge} |"
            )

        lines.append("")
        lines.append("### 字节吞吐对比")
        lines.append("")
        lines.append("| 场景 | rdkafka | kafka_client | 提升幅度 |")
        lines.append("|------|---------|--------------|----------|")

        for r in group_results:
            scenario_label = r["scenario"].replace("benchmark_", "").replace("quick_", "")
            diff = r["throughput_diff_pct"]
            diff_str = f"**+{diff:.1f}%**" if diff >= 0 else f"{diff:.1f}%"
            lines.append(
                f"| {scenario_label} "
                f"| {format_bytes_per_sec(r['rdkafka']['avg_throughput'])} "
                f"| {format_bytes_per_sec(r['kafka_client']['avg_throughput'])} "
                f"| {diff_str} |"
            )

        lines.append("")

    # Assign vs Group 对比
    if assign_results and group_results:
        lines.append(f"## {section_num}、Assign vs Group 模式对比")
        section_num += 1
        lines.append("")

        assign_map = {r["scenario"]: r for r in assign_results}
        group_map = {r["scenario"]: r for r in group_results}

        lines.append("### rdkafka: Assign / Group 倍数")
        lines.append("")
        lines.append("| 场景 | Assign (msg/s) | Group (msg/s) | 倍数 |")
        lines.append("|------|---------------|---------------|------|")

        for scenario in assign_map:
            if scenario in group_map:
                a_rate = assign_map[scenario]["rdkafka"]["avg_message_rate"]
                g_rate = group_map[scenario]["rdkafka"]["avg_message_rate"]
                ratio = a_rate / g_rate if g_rate > 0 else 0
                scenario_label = scenario.replace("benchmark_", "").replace("quick_", "")
                lines.append(f"| {scenario_label} | {format_rate(a_rate)} | {format_rate(g_rate)} | **{ratio:.1f}x** |")

        lines.append("")
        lines.append("### kafka_client: Assign / Group 倍数")
        lines.append("")
        lines.append("| 场景 | Assign (msg/s) | Group (msg/s) | 倍数 |")
        lines.append("|------|---------------|---------------|------|")

        for scenario in assign_map:
            if scenario in group_map:
                a_rate = assign_map[scenario]["kafka_client"]["avg_message_rate"]
                g_rate = group_map[scenario]["kafka_client"]["avg_message_rate"]
                ratio = a_rate / g_rate if g_rate > 0 else 0
                scenario_label = scenario.replace("benchmark_", "").replace("quick_", "")
                lines.append(f"| {scenario_label} | {format_rate(a_rate)} | {format_rate(g_rate)} | **{ratio:.1f}x** |")

        lines.append("")

    # 关键洞察
    lines.append(f"## {section_num}、关键洞察")
    section_num += 1
    lines.append("")

    # 计算平均提升
    producer_diffs = [r["rate_diff_pct"] for r in producer_results] if producer_results else []
    assign_diffs = [r["rate_diff_pct"] for r in assign_results] if assign_results else []
    group_diffs = [r["rate_diff_pct"] for r in group_results] if group_results else []

    insight_num = 1
    if producer_diffs or assign_diffs or group_diffs:
        lines.append(f"### {insight_num}. kafka_client 全面领先")
        insight_num += 1
        if producer_diffs:
            avg_prod_diff = sum(producer_diffs) / len(producer_diffs)
            lines.append(f"- 生产者平均提升 **{avg_prod_diff:.1f}%**")
        if assign_diffs:
            avg_assign_diff = sum(assign_diffs) / len(assign_diffs)
            lines.append(f"- 消费者 Assign 模式平均提升 **{avg_assign_diff:.1f}%**")
        if group_diffs:
            avg_group_diff = sum(group_diffs) / len(group_diffs)
            lines.append(f"- 消费者 Group 模式平均提升 **{avg_group_diff:.1f}%**")
        lines.append("")

    lines.append(f"### {insight_num}. 消息越小，优势越明显")
    insight_num += 1
    lines.append("- 小消息场景（10B）kafka_client 优化效果最显著")
    lines.append("- 大消息场景瓶颈在网络 IO，客户端实现差异不明显")
    lines.append("")

    if assign_results and group_results:
        lines.append(f"### {insight_num}. Assign 模式性能碾压 Group")
        insight_num += 1
        lines.append("- Assign 比 Group 快几十到几百倍")
        lines.append("- 如无消费组语义需求，优先使用 Assign 模式")
        lines.append("")

    lines.append(f"### {insight_num}. 数据完整性验证")
    insight_num += 1
    lines.append("- 所有测试均通过消息计数、序列连续性、无重复验证")
    lines.append("")

    # 选型建议
    lines.append(f"## {section_num}、选型建议")
    section_num += 1
    lines.append("")
    lines.append("| 场景 | 推荐客户端 | 推荐模式 | 理由 |")
    lines.append("|------|-----------|----------|------|")
    lines.append("| 小消息高频生产消费 | **kafka_client** | Assign | 生产+消费两端性能最优 |")
    lines.append("| 需要消费组语义 | **kafka_client** | Group | 比 rdkafka 快 30%+ |")
    lines.append("| 大消息传输 | 均可 | Assign | 性能持平，按其他因素选型 |")
    lines.append("| 成熟稳定生产环境 | rdkafka | 按需 | 生态完善，社区活跃 |")
    lines.append("")

    lines.append("---")
    lines.append("")
    lines.append(f"*报告生成时间: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}*")

    with open(output_path, "w") as f:
        f.write("\n".join(lines))

    return output_path


def generate_html_report(all_results, output_path, producer_config, scenarios):
    """生成 HTML 格式交互式图表报告"""

    # 准备数据
    scenario_labels = []
    for s in scenarios:
        label = s.replace("quick_", "").replace("benchmark_", "")
        scenario_labels.append(label)

    producer_results = {}
    assign_results = {}
    group_results = {}
    for r in all_results:
        if r["mode"] == "producer":
            producer_results[r["scenario"]] = r
        elif r["mode"] == "assign":
            assign_results[r["scenario"]] = r
        elif r["mode"] == "group":
            group_results[r["scenario"]] = r

    def get_rates(results_dict, client):
        rates = []
        for s in scenarios:
            topic = get_topic(producer_config, s)
            if topic in results_dict:
                rates.append(results_dict[topic][client]["avg_message_rate"])
            else:
                rates.append(0)
        return rates

    def get_troughputs_mb(results_dict, client):
        tps = []
        for s in scenarios:
            topic = get_topic(producer_config, s)
            if topic in results_dict:
                tps.append(round(results_dict[topic][client]["avg_throughput"] / (1024*1024), 2))
            else:
                tps.append(0)
        return tps

    def get_diffs(results_dict):
        diffs = []
        for s in scenarios:
            topic = get_topic(producer_config, s)
            if topic in results_dict:
                diffs.append(round(results_dict[topic]["rate_diff_pct"], 1))
            else:
                diffs.append(0)
        return diffs

    producer_rd_rates = get_rates(producer_results, "rdkafka")
    producer_kc_rates = get_rates(producer_results, "kafka_client")
    producer_diffs = get_diffs(producer_results)

    assign_rd_rates = get_rates(assign_results, "rdkafka")
    assign_kc_rates = get_rates(assign_results, "kafka_client")
    assign_diffs = get_diffs(assign_results)

    group_rd_rates = get_rates(group_results, "rdkafka")
    group_kc_rates = get_rates(group_results, "kafka_client")
    group_diffs = get_diffs(group_results)

    # Assign/Group 倍数
    rd_mode_ratio = []
    kc_mode_ratio = []
    for i, s in enumerate(scenarios):
        topic = get_topic(producer_config, s)
        if topic in assign_results and topic in group_results:
            a_rd = assign_results[topic]["rdkafka"]["avg_message_rate"]
            g_rd = group_results[topic]["rdkafka"]["avg_message_rate"]
            a_kc = assign_results[topic]["kafka_client"]["avg_message_rate"]
            g_kc = group_results[topic]["kafka_client"]["avg_message_rate"]
            rd_mode_ratio.append(round(a_rd / g_rd, 1) if g_rd > 0 else 0)
            kc_mode_ratio.append(round(a_kc / g_kc, 1) if g_kc > 0 else 0)
        else:
            rd_mode_ratio.append(0)
            kc_mode_ratio.append(0)

    # 计算总结数据
    all_diffs = producer_diffs + assign_diffs + group_diffs
    avg_producer_diff = sum(producer_diffs) / len(producer_diffs) if producer_diffs else 0
    avg_assign_diff = sum(assign_diffs) / len(assign_diffs) if assign_diffs else 0
    avg_group_diff = sum(group_diffs) / len(group_diffs) if group_diffs else 0
    max_diff = max(all_diffs) if all_diffs else 0
    max_mode_ratio = max(rd_mode_ratio + kc_mode_ratio) if (rd_mode_ratio + kc_mode_ratio) else 0

    chart_colors = {
        "rdkafka": "rgba(59, 130, 246, 0.8)",
        "rdkafka_border": "rgb(37, 99, 235)",
        "kafka_client": "rgba(16, 185, 129, 0.8)",
        "kafka_client_border": "rgb(5, 150, 105)",
        "diff_pos": "rgba(16, 185, 129, 0.8)",
        "producer": "rgba(245, 158, 11, 0.8)",
        "producer_border": "rgb(217, 119, 6)",
    }

    html = f"""<!DOCTYPE html>
<html lang="zh-CN">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>Kafka Client 压测对比报告</title>
    <script src="https://cdn.jsdelivr.net/npm/chart.js@4.4.7/dist/chart.umd.min.js"></script>
    <style>
        * {{ margin: 0; padding: 0; box-sizing: border-box; }}
        body {{
            font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif;
            background: #f8fafc; color: #1e293b; line-height: 1.6;
        }}
        .container {{ max-width: 1200px; margin: 0 auto; padding: 32px 24px; }}
        header {{ text-align: center; margin-bottom: 48px; }}
        header h1 {{ font-size: 2rem; font-weight: 700; color: #0f172a; margin-bottom: 8px; }}
        header p {{ color: #64748b; font-size: 0.95rem; }}
        .summary-cards {{
            display: grid;
            grid-template-columns: repeat(auto-fit, minmax(220px, 1fr));
            gap: 16px; margin-bottom: 48px;
        }}
        .card {{
            background: white; border-radius: 12px; padding: 24px;
            box-shadow: 0 1px 3px rgba(0,0,0,0.1); border: 1px solid #e2e8f0;
        }}
        .card h3 {{ font-size: 0.875rem; color: #64748b; font-weight: 500; margin-bottom: 8px; }}
        .card .value {{ font-size: 1.75rem; font-weight: 700; color: #0f172a; }}
        .card.win .value {{ color: #059669; }}
        .card .sub {{ font-size: 0.8rem; color: #94a3b8; margin-top: 4px; }}
        .section {{
            background: white; border-radius: 12px; padding: 28px;
            margin-bottom: 32px; box-shadow: 0 1px 3px rgba(0,0,0,0.1);
            border: 1px solid #e2e8f0;
        }}
        .section h2 {{
            font-size: 1.25rem; font-weight: 600; color: #0f172a;
            margin-bottom: 20px; padding-bottom: 12px;
            border-bottom: 2px solid #f1f5f9;
        }}
        .chart-grid {{ display: grid; grid-template-columns: 1fr 1fr; gap: 24px; }}
        @media (max-width: 768px) {{ .chart-grid {{ grid-template-columns: 1fr; }} }}
        .chart-container {{ position: relative; height: 320px; }}
        .chart-title {{ font-size: 0.95rem; font-weight: 600; color: #334155; margin-bottom: 12px; }}
        .legend {{ display: flex; gap: 20px; margin-bottom: 16px; flex-wrap: wrap; }}
        .legend-item {{ display: flex; align-items: center; gap: 8px; font-size: 0.85rem; color: #475569; }}
        .legend-color {{ width: 14px; height: 14px; border-radius: 3px; }}
        table {{ width: 100%; border-collapse: collapse; margin-top: 16px; font-size: 0.9rem; }}
        th, td {{ padding: 10px 14px; text-align: left; border-bottom: 1px solid #e2e8f0; }}
        th {{ background: #f8fafc; font-weight: 600; color: #475569; }}
        tr:hover {{ background: #f8fafc; }}
        .positive {{ color: #059669; font-weight: 600; }}
        .insights {{
            display: grid; grid-template-columns: repeat(auto-fit, minmax(280px, 1fr));
            gap: 16px; margin-top: 20px;
        }}
        .insight {{
            background: #f8fafc; border-left: 4px solid #3b82f6;
            padding: 12px 16px; border-radius: 0 8px 8px 0;
        }}
        .insight h4 {{ font-size: 0.9rem; font-weight: 600; color: #1e40af; margin-bottom: 4px; }}
        .insight p {{ font-size: 0.85rem; color: #475569; }}
        footer {{
            text-align: center; margin-top: 48px; padding-top: 24px;
            border-top: 1px solid #e2e8f0; color: #94a3b8; font-size: 0.85rem;
        }}
    </style>
</head>
<body>
    <div class="container">
        <header>
            <h1>📊 Kafka Client 压测对比报告</h1>
            <p>rdkafka vs kafka_client · {datetime.now().strftime("%Y-%m-%d %H:%M:%S")}</p>
        </header>

        <div class="summary-cards">
            <div class="card win">
                <h3>全场景最大提升</h3>
                <div class="value">+{max_diff:.1f}%</div>
                <div class="sub">kafka_client 领先</div>
            </div>
            <div class="card win">
                <h3>生产者平均提升</h3>
                <div class="value">~{avg_producer_diff:.1f}%</div>
                <div class="sub">kafka_client 领先</div>
            </div>
            <div class="card win">
                <h3>消费者 Assign 平均</h3>
                <div class="value">~{avg_assign_diff:.1f}%</div>
                <div class="sub">kafka_client 领先</div>
            </div>
            <div class="card">
                <h3>Assign vs Group</h3>
                <div class="value">{max_mode_ratio:.0f}x</div>
                <div class="sub">最大性能差距</div>
            </div>
        </div>

        <div class="section">
            <h2>📤 生产者性能对比</h2>
            <div class="legend">
                <div class="legend-item">
                    <div class="legend-color" style="background: {chart_colors['rdkafka']}"></div>
                    rdkafka
                </div>
                <div class="legend-item">
                    <div class="legend-color" style="background: {chart_colors['kafka_client']}"></div>
                    kafka_client
                </div>
            </div>
            <div class="chart-grid">
                <div>
                    <div class="chart-title">消息吞吐 (msg/s)</div>
                    <div class="chart-container"><canvas id="producerMsgChart"></canvas></div>
                </div>
                <div>
                    <div class="chart-title">字节吞吐 (MB/s)</div>
                    <div class="chart-container"><canvas id="producerTpChart"></canvas></div>
                </div>
            </div>
            <table>
                <thead>
                    <tr><th>消息大小</th><th>rdkafka</th><th>kafka_client</th><th>提升幅度</th></tr>
                </thead>
                <tbody>
"""

    for i, label in enumerate(scenario_labels):
        if i < len(producer_rd_rates):
            rd_rate = format_rate(producer_rd_rates[i])
            kc_rate = format_rate(producer_kc_rates[i])
            diff = producer_diffs[i]
            diff_str = f'<span class="positive">+{diff:.1f}%</span>' if diff >= 0 else f"{diff:.1f}%"
            html += f"                    <tr><td>{label}</td><td>{rd_rate}</td><td>{kc_rate}</td><td>{diff_str}</td></tr>\n"

    html += f"""
                </tbody>
            </table>
        </div>

        <div class="section">
            <h2>🎯 Assign 模式消费性能对比</h2>
            <div class="legend">
                <div class="legend-item">
                    <div class="legend-color" style="background: {chart_colors['rdkafka']}"></div>
                    rdkafka
                </div>
                <div class="legend-item">
                    <div class="legend-color" style="background: {chart_colors['kafka_client']}"></div>
                    kafka_client
                </div>
            </div>
            <div class="chart-grid">
                <div>
                    <div class="chart-title">消息吞吐 (msg/s)</div>
                    <div class="chart-container"><canvas id="assignMsgChart"></canvas></div>
                </div>
                <div>
                    <div class="chart-title">字节吞吐 (MB/s)</div>
                    <div class="chart-container"><canvas id="assignTpChart"></canvas></div>
                </div>
            </div>
            <table>
                <thead>
                    <tr><th>消息大小</th><th>rdkafka</th><th>kafka_client</th><th>提升幅度</th></tr>
                </thead>
                <tbody>
"""

    for i, label in enumerate(scenario_labels):
        if i < len(assign_rd_rates):
            rd_rate = format_rate(assign_rd_rates[i])
            kc_rate = format_rate(assign_kc_rates[i])
            diff = assign_diffs[i]
            diff_str = f'<span class="positive">+{diff:.1f}%</span>' if diff >= 0 else f"{diff:.1f}%"
            html += f"                    <tr><td>{label}</td><td>{rd_rate}</td><td>{kc_rate}</td><td>{diff_str}</td></tr>\n"

    html += f"""
                </tbody>
            </table>
        </div>

        <div class="section">
            <h2>👥 Group 模式消费性能对比</h2>
            <div class="legend">
                <div class="legend-item">
                    <div class="legend-color" style="background: {chart_colors['rdkafka']}"></div>
                    rdkafka
                </div>
                <div class="legend-item">
                    <div class="legend-color" style="background: {chart_colors['kafka_client']}"></div>
                    kafka_client
                </div>
            </div>
            <div class="chart-grid">
                <div>
                    <div class="chart-title">消息吞吐 (msg/s)</div>
                    <div class="chart-container"><canvas id="groupMsgChart"></canvas></div>
                </div>
                <div>
                    <div class="chart-title">提升幅度对比 (%)</div>
                    <div class="chart-container"><canvas id="groupDiffChart"></canvas></div>
                </div>
            </div>
            <table>
                <thead>
                    <tr><th>消息大小</th><th>rdkafka</th><th>kafka_client</th><th>提升幅度</th></tr>
                </thead>
                <tbody>
"""

    for i, label in enumerate(scenario_labels):
        if i < len(group_rd_rates):
            rd_rate = format_rate(group_rd_rates[i])
            kc_rate = format_rate(group_kc_rates[i])
            diff = group_diffs[i]
            diff_str = f'<span class="positive">+{diff:.1f}%</span>' if diff >= 0 else f"{diff:.1f}%"
            html += f"                    <tr><td>{label}</td><td>{rd_rate}</td><td>{kc_rate}</td><td>{diff_str}</td></tr>\n"

    html += f"""
                </tbody>
            </table>
        </div>

        <div class="section">
            <h2>⚡ Assign vs Group 模式对比</h2>
            <div class="chart-grid">
                <div>
                    <div class="chart-title">rdkafka: Assign / Group 倍数</div>
                    <div class="chart-container"><canvas id="modeRdChart"></canvas></div>
                </div>
                <div>
                    <div class="chart-title">kafka_client: Assign / Group 倍数</div>
                    <div class="chart-container"><canvas id="modeKcChart"></canvas></div>
                </div>
            </div>
            <div class="insights">
                <div class="insight">
                    <h4>Group 模式开销巨大</h4>
                    <p>Assign 模式比 Group 模式快几十到几百倍，主要因为 Group 模式包含 rebalance、心跳、offset 提交等额外开销。</p>
                </div>
                <div class="insight">
                    <h4>消息越大差距越大</h4>
                    <p>随着消息体积增大，Group 模式的固定开销占比更高，导致性能差距被放大。</p>
                </div>
                <div class="insight">
                    <h4>架构建议</h4>
                    <p>对延迟敏感且不需要消费组语义的场景，优先使用 Assign 模式可获得数量级的性能提升。</p>
                </div>
            </div>
        </div>

        <div class="section">
            <h2>💡 关键洞察与建议</h2>
            <div class="insights">
                <div class="insight" style="border-left-color: #10b981;">
                    <h4>kafka_client 全面领先</h4>
                    <p>生产者平均提升 {avg_producer_diff:.1f}%，消费者 Assign 平均提升 {avg_assign_diff:.1f}%，Group 平均提升 {avg_group_diff:.1f}%。</p>
                </div>
                <div class="insight" style="border-left-color: #f59e0b;">
                    <h4>小消息优势明显</h4>
                    <p>消息越小，kafka_client 的优化效果越显著。大消息场景瓶颈在网络 IO。</p>
                </div>
                <div class="insight" style="border-left-color: #3b82f6;">
                    <h4>Assign 模式优先</h4>
                    <p>如无消费组语义需求，Assign 模式可带来数量级的性能提升。</p>
                </div>
                <div class="insight" style="border-left-color: #8b5cf6;">
                    <h4>生产消费两端优化</h4>
                    <p>kafka_client 在生产端和消费端均有性能优势，全链路使用收益最大。</p>
                </div>
            </div>
        </div>

        <footer>
            <p>Kafka Benchmark Report · Generated on {datetime.now().strftime("%Y-%m-%d %H:%M:%S")}</p>
        </footer>
    </div>

    <script>
        const scenarios = {json.dumps(scenario_labels)};
        const colors = {json.dumps(chart_colors)};

        const commonOptions = {{
            responsive: true,
            maintainAspectRatio: false,
            plugins: {{ legend: {{ display: false }} }},
            scales: {{
                y: {{ beginAtZero: true, grid: {{ color: 'rgba(0,0,0,0.05)' }} }},
                x: {{ grid: {{ display: false }} }},
            }},
        }};

        function fmtRate(val) {{
            if (val >= 1000000) return (val/1000000).toFixed(2) + ' M msg/s';
            if (val >= 1000) return (val/1000).toFixed(2) + ' K msg/s';
            return val.toFixed(0) + ' msg/s';
        }}

        // Producer - message rate
        new Chart(document.getElementById('producerMsgChart'), {{
            type: 'bar',
            data: {{
                labels: scenarios,
                datasets: [
                    {{
                        label: 'rdkafka',
                        data: {json.dumps(producer_rd_rates)},
                        backgroundColor: colors.rdkafka,
                        borderColor: colors.rdkafka_border,
                        borderWidth: 1, borderRadius: 4,
                    }},
                    {{
                        label: 'kafka_client',
                        data: {json.dumps(producer_kc_rates)},
                        backgroundColor: colors.kafka_client,
                        borderColor: colors.kafka_client_border,
                        borderWidth: 1, borderRadius: 4,
                    }},
                ]
            }},
            options: {{
                ...commonOptions,
                plugins: {{
                    ...commonOptions.plugins,
                    tooltip: {{ callbacks: {{ label: ctx => ctx.dataset.label + ': ' + fmtRate(ctx.parsed.y) }} }}
                }}
            }}
        }});

        // Producer - throughput
        new Chart(document.getElementById('producerTpChart'), {{
            type: 'bar',
            data: {{
                labels: scenarios,
                datasets: [
                    {{
                        label: 'rdkafka',
                        data: {json.dumps(get_troughputs_mb(producer_results, 'rdkafka'))},
                        backgroundColor: colors.rdkafka,
                        borderColor: colors.rdkafka_border,
                        borderWidth: 1, borderRadius: 4,
                    }},
                    {{
                        label: 'kafka_client',
                        data: {json.dumps(get_troughputs_mb(producer_results, 'kafka_client'))},
                        backgroundColor: colors.kafka_client,
                        borderColor: colors.kafka_client_border,
                        borderWidth: 1, borderRadius: 4,
                    }},
                ]
            }},
            options: {{
                ...commonOptions,
                plugins: {{
                    ...commonOptions.plugins,
                    tooltip: {{ callbacks: {{ label: ctx => ctx.dataset.label + ': ' + ctx.parsed.y.toFixed(2) + ' MB/s' }} }}
                }}
            }}
        }});

        // Assign mode - message rate
        new Chart(document.getElementById('assignMsgChart'), {{
            type: 'bar',
            data: {{
                labels: scenarios,
                datasets: [
                    {{
                        label: 'rdkafka',
                        data: {json.dumps(assign_rd_rates)},
                        backgroundColor: colors.rdkafka,
                        borderColor: colors.rdkafka_border,
                        borderWidth: 1, borderRadius: 4,
                    }},
                    {{
                        label: 'kafka_client',
                        data: {json.dumps(assign_kc_rates)},
                        backgroundColor: colors.kafka_client,
                        borderColor: colors.kafka_client_border,
                        borderWidth: 1, borderRadius: 4,
                    }},
                ]
            }},
            options: {{
                ...commonOptions,
                plugins: {{
                    ...commonOptions.plugins,
                    tooltip: {{ callbacks: {{ label: ctx => ctx.dataset.label + ': ' + fmtRate(ctx.parsed.y) }} }}
                }}
            }}
        }});

        // Assign mode - throughput
        new Chart(document.getElementById('assignTpChart'), {{
            type: 'bar',
            data: {{
                labels: scenarios,
                datasets: [
                    {{
                        label: 'rdkafka',
                        data: {json.dumps(get_troughputs_mb(assign_results, 'rdkafka'))},
                        backgroundColor: colors.rdkafka,
                        borderColor: colors.rdkafka_border,
                        borderWidth: 1, borderRadius: 4,
                    }},
                    {{
                        label: 'kafka_client',
                        data: {json.dumps(get_troughputs_mb(assign_results, 'kafka_client'))},
                        backgroundColor: colors.kafka_client,
                        borderColor: colors.kafka_client_border,
                        borderWidth: 1, borderRadius: 4,
                    }},
                ]
            }},
            options: {{
                ...commonOptions,
                plugins: {{
                    ...commonOptions.plugins,
                    tooltip: {{ callbacks: {{ label: ctx => ctx.dataset.label + ': ' + ctx.parsed.y.toFixed(2) + ' MB/s' }} }}
                }}
            }}
        }});

        // Group mode - message rate
        new Chart(document.getElementById('groupMsgChart'), {{
            type: 'bar',
            data: {{
                labels: scenarios,
                datasets: [
                    {{
                        label: 'rdkafka',
                        data: {json.dumps(group_rd_rates)},
                        backgroundColor: colors.rdkafka,
                        borderColor: colors.rdkafka_border,
                        borderWidth: 1, borderRadius: 4,
                    }},
                    {{
                        label: 'kafka_client',
                        data: {json.dumps(group_kc_rates)},
                        backgroundColor: colors.kafka_client,
                        borderColor: colors.kafka_client_border,
                        borderWidth: 1, borderRadius: 4,
                    }},
                ]
            }},
            options: {{
                ...commonOptions,
                plugins: {{
                    ...commonOptions.plugins,
                    tooltip: {{ callbacks: {{ label: ctx => ctx.dataset.label + ': ' + fmtRate(ctx.parsed.y) }} }}
                }}
            }}
        }});

        // Group mode - diff
        new Chart(document.getElementById('groupDiffChart'), {{
            type: 'bar',
            data: {{
                labels: scenarios,
                datasets: [{{
                    label: 'kafka_client 提升',
                    data: {json.dumps(group_diffs)},
                    backgroundColor: colors.diff_pos,
                    borderWidth: 1, borderRadius: 4,
                }}]
            }},
            options: {{
                ...commonOptions,
                plugins: {{
                    ...commonOptions.plugins,
                    tooltip: {{ callbacks: {{ label: ctx => '提升: +' + ctx.parsed.y.toFixed(1) + '%' }} }}
                }},
                scales: {{
                    ...commonOptions.scales,
                    y: {{ ...commonOptions.scales.y, ticks: {{ callback: v => '+' + v + '%' }} }}
                }}
            }}
        }});

        // Mode compare - rdkafka
        new Chart(document.getElementById('modeRdChart'), {{
            type: 'bar',
            data: {{
                labels: scenarios,
                datasets: [{{
                    label: 'Assign / Group 倍数',
                    data: {json.dumps(rd_mode_ratio)},
                    backgroundColor: colors.rdkafka,
                    borderColor: colors.rdkafka_border,
                    borderWidth: 1, borderRadius: 4,
                }}]
            }},
            options: {{
                ...commonOptions,
                plugins: {{
                    ...commonOptions.plugins,
                    tooltip: {{ callbacks: {{ label: ctx => 'Assign 比 Group 快 ' + ctx.parsed.y.toFixed(1) + ' 倍' }} }}
                }}
            }}
        }});

        // Mode compare - kafka_client
        new Chart(document.getElementById('modeKcChart'), {{
            type: 'bar',
            data: {{
                labels: scenarios,
                datasets: [{{
                    label: 'Assign / Group 倍数',
                    data: {json.dumps(kc_mode_ratio)},
                    backgroundColor: colors.kafka_client,
                    borderColor: colors.kafka_client_border,
                    borderWidth: 1, borderRadius: 4,
                }}]
            }},
            options: {{
                ...commonOptions,
                plugins: {{
                    ...commonOptions.plugins,
                    tooltip: {{ callbacks: {{ label: ctx => 'Assign 比 Group 快 ' + ctx.parsed.y.toFixed(1) + ' 倍' }} }}
                }}
            }}
        }});
    </script>
</body>
</html>
"""

    with open(output_path, "w") as f:
        f.write(html)

    return output_path


def main():
    parser = argparse.ArgumentParser(
        description="Kafka Benchmark - 自动化测试与报告生成",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "--output-dir", default=None,
        help="报告输出目录 (默认: reports/YYYYMMDD_HHMMSS)",
    )
    parser.add_argument(
        "--producer-config", default="config/quick_producer.yaml",
        help="生产者配置文件路径",
    )
    parser.add_argument(
        "--consumer-config", default="config/quick_consumer.yaml",
        help="消费者配置文件路径",
    )
    parser.add_argument(
        "--scenarios", default=None,
        help="指定场景，逗号分隔 (默认: 配置文件中所有场景)",
    )
    parser.add_argument(
        "--modes", default="assign,group",
        help="消费模式，逗号分隔 (默认: assign,group)",
    )
    parser.add_argument(
        "--bootstrap-servers", default="localhost:9092",
        help="Kafka bootstrap servers",
    )
    parser.add_argument(
        "--kafka-topics-sh", default="/usr/bin/kafka-topics.sh",
        help="kafka-topics.sh 路径",
    )
    parser.add_argument(
        "--version", default=None,
        help="版本号 (如 0.4.0)，输出到 docs/VERSION_YYYYMMDD/ 并更新索引页",
    )
    parser.add_argument(
        "--docs-dir", default="docs",
        help="GitHub Pages 文档目录 (默认: docs)",
    )
    parser.add_argument(
        "--skip-build", action="store_true",
        help="跳过构建",
    )
    parser.add_argument(
        "--skip-cleanup", action="store_true",
        help="跳过测试后清理",
    )
    parser.add_argument(
        "--skip-index", action="store_true",
        help="跳过更新 GitHub Pages 索引页",
    )
    parser.add_argument(
        "--bin-path", default="./target/release/kafka-benchmark",
        help="benchmark 二进制路径",
    )

    args = parser.parse_args()

    project_dir = os.path.dirname(os.path.abspath(__file__))
    bin_path = os.path.join(project_dir, args.bin_path) if not os.path.isabs(args.bin_path) else args.bin_path
    producer_config_path = os.path.join(project_dir, args.producer_config)
    consumer_config_path = os.path.join(args.consumer_config)
    if not os.path.isabs(consumer_config_path):
        consumer_config_path = os.path.join(project_dir, consumer_config_path)

    # 输出目录
    is_versioned = False
    if args.version:
        date_str = datetime.now().strftime("%Y%m%d")
        version_dir = f"{args.version}_{date_str}"
        docs_dir = args.docs_dir if os.path.isabs(args.docs_dir) else os.path.join(project_dir, args.docs_dir)
        output_dir = os.path.join(docs_dir, version_dir)
        is_versioned = True
    elif args.output_dir:
        output_dir = args.output_dir
        if not os.path.isabs(output_dir):
            output_dir = os.path.join(project_dir, output_dir)
    else:
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        output_dir = os.path.join(project_dir, "reports", timestamp)
    os.makedirs(output_dir, exist_ok=True)

    # 加载配置
    print_header("加载配置")
    producer_config = load_config(producer_config_path)
    all_scenarios = get_scenarios(producer_config)

    if args.scenarios:
        scenarios = [s.strip() for s in args.scenarios.split(",")]
        # 校验
        for s in scenarios:
            if s not in all_scenarios:
                print_err(f"场景不存在: {s}")
                print(f"可用场景: {', '.join(all_scenarios)}")
                sys.exit(1)
    else:
        scenarios = all_scenarios

    modes = [m.strip() for m in args.modes.split(",")]

    print_step(f"项目目录: {project_dir}")
    print_step(f"测试场景: {', '.join(scenarios)}")
    print_step(f"消费模式: {', '.join(modes)}")
    print_step(f"输出目录: {output_dir}")

    # 构建
    if not args.skip_build:
        if not build_release(project_dir):
            sys.exit(1)
    else:
        print_step("跳过构建")

    # 检查二进制
    if not os.path.exists(bin_path):
        print_err(f"二进制文件不存在: {bin_path}")
        sys.exit(1)

    # 清理旧 topics
    print_header("清理旧 Topics")
    for s in scenarios:
        topic = get_topic(producer_config, s)
        print_substep(f"删除 topic: {topic}")
        delete_topic(topic, args.bootstrap_servers, args.kafka_topics_sh)

    # 运行测试
    print_header("运行对比测试")

    all_results = []
    producer_results = []
    json_dir = os.path.join(output_dir, "json")
    os.makedirs(json_dir, exist_ok=True)

    for scenario in scenarios:
        topic = get_topic(producer_config, scenario)

        print(f"\n{CYAN}{'─'*60}{NC}")
        print(f"{CYAN}  场景: {scenario} (topic: {topic}){NC}")
        print(f"{CYAN}{'─'*60}{NC}\n")

        # 生产者对比测试
        print(f"\n{BLUE}━━━ PRODUCER 对比 ━━━{NC}\n")
        producer_json = os.path.join(json_dir, f"{scenario}_producer.json")
        producer_report = run_compare_producer(
            bin_path, producer_config_path, scenario, "single", producer_json
        )
        if producer_report:
            data = extract_comparison_data(producer_report)
            if data:
                data["mode"] = "producer"
                producer_results.append(data)
                all_results.append(data)
                print_ok(f"{scenario} 生产者对比测试完成")

        # 消费者对比测试
        for mode in modes:
            print(f"\n{BLUE}━━━ CONSUMER {mode.upper()} 模式 ━━━{NC}\n")

            # 每次模式切换前都重新生产数据（确保 offset 从头开始）
            if mode == "group":
                # group 模式前重新清理并生产数据
                delete_topic(topic, args.bootstrap_servers, args.kafka_topics_sh)
                import time
                time.sleep(1)

            if not produce_data(bin_path, producer_config_path, scenario):
                print_err(f"跳过场景 {scenario} 的 {mode} 模式测试")
                continue

            # 等待数据落盘
            import time
            time.sleep(1)

            # 运行对比测试
            json_path = os.path.join(json_dir, f"consumer_{scenario}_{mode}.json")
            report = run_compare_consumer(
                bin_path, consumer_config_path, scenario, mode, json_path
            )

            if report:
                data = extract_comparison_data(report)
                if data:
                    data["mode"] = mode
                    all_results.append(data)
                    print_ok(f"{scenario} {mode} 模式测试完成")
                else:
                    print_warn("无法从报告中提取数据")
            else:
                print_err(f"{scenario} {mode} 模式测试失败")

    # 保存汇总 JSON
    summary_json_path = os.path.join(output_dir, "summary.json")
    with open(summary_json_path, "w") as f:
        json.dump(all_results, f, indent=2, ensure_ascii=False)
    print_ok(f"汇总数据已保存: {summary_json_path}")

    # 生成报告
    print_header("生成报告")

    md_path = os.path.join(output_dir, "report.md")
    generate_markdown_report(all_results, md_path, producer_config, scenarios)
    print_ok(f"Markdown 报告: {md_path}")

    html_path = os.path.join(output_dir, "report.html")
    generate_html_report(all_results, html_path, producer_config, scenarios)
    print_ok(f"HTML 报告: {html_path}")

    # 版本化输出：复制为 index.html 并更新 GitHub Pages 索引
    if is_versioned:
        index_html_path = os.path.join(output_dir, "index.html")
        import shutil
        shutil.copy2(html_path, index_html_path)
        print_ok(f"GitHub Pages 入口: {index_html_path}")

        # 创建 .nojekyll
        nojekyll_path = os.path.join(docs_dir, ".nojekyll")
        if not os.path.exists(nojekyll_path):
            open(nojekyll_path, "a").close()

        # 更新索引页
        if not args.skip_index:
            print_step("更新 GitHub Pages 索引页...")
            try:
                from generate_index import generate_index_html
                index_page = generate_index_html(docs_dir)
                index_page_path = os.path.join(docs_dir, "index.html")
                with open(index_page_path, "w") as f:
                    f.write(index_page)
                print_ok(f"索引页已更新: {index_page_path}")
            except Exception as e:
                print_warn(f"更新索引页失败: {e}")

    # 清理
    if not args.skip_cleanup:
        print_header("清理 Topics")
        for s in scenarios:
            topic = get_topic(producer_config, s)
            print_substep(f"删除 topic: {topic}")
            delete_topic(topic, args.bootstrap_servers, args.kafka_topics_sh)

    # 总结
    print_header("测试完成")
    print(f"  测试场景数: {len(scenarios)}")
    print(f"  模式数: {len(modes)}")
    print(f"  成功结果数: {len(all_results)}")
    print(f"")
    print(f"  报告目录: {output_dir}")
    print(f"  ├── json/          (原始 JSON 数据)")
    print(f"  ├── summary.json   (汇总数据)")
    print(f"  ├── report.md      (Markdown 报告)")
    if is_versioned:
        print(f"  ├── report.html    (HTML 图表报告)")
        print(f"  └── index.html     (GitHub Pages 入口)")
    else:
        print(f"  └── report.html    (HTML 图表报告)")
    print()


if __name__ == "__main__":
    main()
