from api_utils import get_stocks, extract_results
# from producer_utils import producer_init
from producer_utils import producer_init, topic

import time

def main():
    producer = producer_init()
    
    while True:
        print("Fetching fresh stock data...")
        try:
            response = get_stocks()
            data = extract_results(response)

            for record in data:
                producer.send(topic, record)
            
            producer.flush()
            print(f"Successfully pushed {len(data)} records to {topic}")

        except Exception as e:
            print(f"Error in stream: {e}")

        # Wait before the next API call (to stay within API limits)
        print("Waiting 60 seconds for next update...")
        time.sleep(60) 

# Remove producer.close() from the main flow so it never shuts down
if __name__ == "__main__":
    main()