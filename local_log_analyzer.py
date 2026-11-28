import re
import os
import hashlib
import ollama

LOCAL_LOG_FILENAME = "AMQERR01.LOG"
MODEL_SLM = "qwen2.5-coder:0.5b"

def normalize_log(line: str) -> str:
    """Removes timestamps, PIDs, and IP addresses to extract the structural error pattern."""
    pattern = re.sub(r'\d{2}/\d{2}/\d{4} \d{2}:\d{2}:\d{2}', '', line)
    pattern = re.sub(r'Process\(\d+\.\d+\)', '', pattern)
    pattern = re.sub(r'\b\d{1,3}\.\d{1,3}\.\d{1,3}\.\d{1,3}\b', '<IP>', pattern)
    return pattern.strip()

def compute_hash(text: str) -> str:
    """Generates a unique MD5 hash for deduplicating recurring anomalies."""
    return hashlib.md5(text.encode('utf-8')).hexdigest()

def fetch_and_analyze_log_stream() -> list:
    """Reads the log file in streaming mode, filtering unique errors (E:) and warnings (W:)."""
    if not os.path.exists(LOCAL_LOG_FILENAME):
        print(f"❌ Error: The file '{LOCAL_LOG_FILENAME}' is not present in the current directory ({os.getcwd()})")
        return []
    
    seen_patterns = set()
    filtered_anomalies = []
    
    try:
        with open(LOCAL_LOG_FILENAME, 'r', encoding='utf-8', errors='ignore') as f:
            for line in f:
                line_str = line.strip()
                if not line_str:
                    continue
                if "AMQ" in line_str and ("E:" in line_str or "W:" in line_str):
                    pattern = normalize_log(line_str)
                    pattern_hash = compute_hash(pattern)
                    if pattern_hash not in seen_patterns:
                        seen_patterns.add(pattern_hash)
                        filtered_anomalies.append((line_str, pattern))
        return filtered_anomalies
    except Exception as e:
        print(f"Error reading local file: {e}")
        return []

def comprehensive_slm_diagnosis(log_line: str) -> str:
    """Queries the local SLM to get a diagnosis, impact, and corrective MQSC commands."""
    prompt = f"""
    You are an IBM MQ Middleware expert. Analyze this log error:
    LOG: {log_line}
    
    Provide concisely in English:
    1. DIAGNOSIS: Root cause.
    2. IMPACT: Severity level.
    3. CORRECTIVE ACTION: Steps and official MQSC commands.
    """
    try:
        res = ollama.chat(
            model=MODEL_SLM,
            messages=[{'role': 'user', 'content': prompt}],
            options={
                'temperature': 0.1,
                'num_predict': 256,
                'num_ctx': 1024
            }
        )
        return res['message']['content']
    except Exception as e:
        return f"Ollama AI call error: {e}"

if __name__ == "__main__":
    anomalies = fetch_and_analyze_log_stream()
    if not anomalies:
        print("No anomalies detected in the local file.")
    for i, (original_log, pattern) in enumerate(anomalies, 1):
        print(f"--- ANOMALY #{i} ---")
        print(f"LOG: {original_log}")
        print(comprehensive_slm_diagnosis(original_log))
        print("=" * 60)
