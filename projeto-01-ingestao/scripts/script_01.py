import requests

API_KEY = "sua_key_aqui"

response = requests.get(
    "https://api.freecurrencyapi.com/v1/latest",
    params={
        "apikey": API_KEY,
        "base_currency": "BRL",
        "currencies": "EUR,USD,JPY",
    }
)

print(response.status_code)   # 200
print(response.json())

