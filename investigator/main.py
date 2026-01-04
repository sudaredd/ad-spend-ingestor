
import json
import os
import time
from confluent_kafka import Consumer, KafkaError
from playwright.sync_api import sync_playwright
import google.generativeai as genai
from dotenv import load_dotenv

# Load environment variables (Kafka config, Gemini API Key)
load_dotenv()

# Gemini Configuration
GEMINI_API_KEY = os.getenv("GEMINI_API_KEY")
if not GEMINI_API_KEY:
    print("WARNING: GEMINI_API_KEY not found in environment variables.")

# Kafka Configuration
KAFKA_CONF = {
    'bootstrap.servers': 'localhost:9092',
    'group.id': 'investigator-group',
    'auto.offset.reset': 'latest'
}
TOPIC = 'anomaly-alerts'

def analyze_page(url):
    """
    Navigates to the URL using Playwright, capturing screenshot and HTML.
    Sends them to Gemini to determine if the site is broken.
    """
    if not GEMINI_API_KEY:
        return {"is_broken": False, "reason": "Gemini API Key missing"}

    with sync_playwright() as p:
        try:
            browser = p.chromium.launch()
            page = browser.new_page()
            
            # Navigate to the URL
            print(f"Navigating to {url}...")
            response = page.goto(url, timeout=30000)

            # Capture content
            screenshot_bytes = page.screenshot(type='jpeg')
            html_content = page.content()
            
            browser.close()

            # --- AI Reasoning with Gemini ---
            genai.configure(api_key=GEMINI_API_KEY)
            model = genai.GenerativeModel('gemini-1.5-pro-latest')

            prompt = """
            Is this landing page broken? Check for server errors, missing buttons, or broken layouts.
            Respond strictly with valid JSON: { "is_broken": boolean, "reason": "string" }.
            Do not include markdown formatting.
            """

            # Create a multimodal prompt (Text + Image)
            # Note: We can also pass HTML text if needed, but screenshot is usually best for visual checks.
            # Convert bytes to "Part" logic or use supported PIL/Blob format. 
            # For this SDK version, we typically pass parts list.
            
            # Simple wrapper for image content
            image_part = {
                "mime_type": "image/jpeg",
                "data": screenshot_bytes
            }

            response_ai = model.generate_content([prompt, image_part])
            
            # Parse JSON
            try:
                result_text = response_ai.text.strip()
                # Remove potential markdown block ```json ... ```
                if result_text.startswith("```json"):
                    result_text = result_text[7:-3]
                elif result_text.startswith("```"):
                     result_text = result_text[3:-3]
                
                analysis = json.loads(result_text)
                return analysis
            except json.JSONDecodeError:
                return {"is_broken": False, "reason": "Failed to parse AI response: " + result_text}

        except Exception as e:
            return {"is_broken": True, "reason": f"Browser navigation or processing failed: {str(e)}"}

def main():
    consumer = Consumer(KAFKA_CONF)
    consumer.subscribe([TOPIC])
    print(f"Investigator Service Listening on {TOPIC}...")

    try:
        while True:
            msg = consumer.poll(1.0)

            if msg is None:
                continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                else:
                    print(msg.error())
                    break

            # Process Message
            try:
                payload = json.loads(msg.value().decode('utf-8'))
                print(f"Received Alert for Client: {payload.get('clientId')}")
                
                url = payload.get('url')
                if url:
                    analysis = analyze_page(url)
                    
                    if analysis.get('is_broken'):
                        print("\n" + "="*50)
                        print(f"🚨 CRITICAL ALERT: Site Outage Confirmed by AI")
                        print(f"URL: {url}")
                        print(f"Reason: {analysis.get('reason')}")
                        print("="*50 + "\n")
                    else:
                        print(f"Site Health Checked: {analysis.get('reason', 'OK')}")

            except json.JSONDecodeError:
                print("Failed to decode Kafka message")

    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()

if __name__ == "__main__":
    main()
