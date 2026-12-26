import requests
url = "https://services.odata.org/V4/TripPinService/People"
all_people = []
page_number = 0
while url is not None:
  response = requests.get(url, timeout = 30)
  print(response.status_code)
  data = response.json()
  page_people = data["value"]
  all_people.extend(page_people)
  page_number = page_number+1
  print(f"Page {page_number}: {len(page_people)} people") 
  url = data.get("@odata.nextLink")
print(f"Total People: {len(all_people)} across {page_number} pages")