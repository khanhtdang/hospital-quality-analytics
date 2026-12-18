import requests

url = (
    "https://data.cms.gov/provider-data/api/1/"
    "metastore/schemas/dataset/items"
)

try:
    response = requests.get(url, timeout=60)
    response.raise_for_status()

    data = response.json()

    print("Successfully connected to CMS API!")
    print(f"HTTP status code: {response.status_code}")
    print(f"Response data type: {type(data).__name__}")

    if isinstance(data, list):
        print(f"Number of datasets returned: {len(data)}")

        print("\nFirst five available datasets:")

        for dataset in data[:5]:
            print(dataset.get("title", "Unknown"))

except requests.exceptions.RequestException as error:
    print(f"Connection failed: {error}")