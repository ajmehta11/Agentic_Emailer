import os
import requests
from dotenv import load_dotenv

load_dotenv()

APOLLO_API_KEY = os.getenv("APOLLO_API_KEY")

# Check credits
url = "https://api.apollo.io/v1/auth/health"
headers = {"X-Api-Key": APOLLO_API_KEY}
resp = requests.get(url, headers=headers)
print("Apollo API Status:")
print(resp.json())

# Try searching with reveal
search_url = "https://api.apollo.io/api/v1/mixed_people/api_search"
payload = {
    "organization_names": ["Federato"],
    "person_titles": ["CEO"],
    "per_page": 1,
    "reveal_personal_emails": True
}
resp2 = requests.post(search_url, headers=headers, json=payload)
print("\nSearch with reveal:")
print(resp2.json())
