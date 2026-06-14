import json

path = "select_clima/city.json"
datos = {}
with open(path, 'r', encoding='utf-8') as archivo:
    datos = json.load(archivo)
print(datos)