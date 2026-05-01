"""
Lista de ~48 capitales del mundo distribuidas equitativamente entre continentes.
Cada ciudad tiene coordenadas y hemisferio (north/south) basado en su latitud.
"""

CITIES = [
    # ============ EUROPA (9) — Todas hemisferio norte ============
    {"city": "Londres", "country": "Reino Unido", "continent": "Europa", "latitude": 51.51, "longitude": -0.13, "hemisphere": "north"},
    {"city": "París", "country": "Francia", "continent": "Europa", "latitude": 48.86, "longitude": 2.35, "hemisphere": "north"},
    {"city": "Berlín", "country": "Alemania", "continent": "Europa", "latitude": 52.52, "longitude": 13.41, "hemisphere": "north"},
    {"city": "Madrid", "country": "España", "continent": "Europa", "latitude": 40.42, "longitude": -3.70, "hemisphere": "north"},
    {"city": "Roma", "country": "Italia", "continent": "Europa", "latitude": 41.90, "longitude": 12.50, "hemisphere": "north"},
    {"city": "Moscú", "country": "Rusia", "continent": "Europa", "latitude": 55.76, "longitude": 37.62, "hemisphere": "north"},
    {"city": "Estocolmo", "country": "Suecia", "continent": "Europa", "latitude": 59.33, "longitude": 18.07, "hemisphere": "north"},
    {"city": "Atenas", "country": "Grecia", "continent": "Europa", "latitude": 37.98, "longitude": 23.73, "hemisphere": "north"},
    {"city": "Lisboa", "country": "Portugal", "continent": "Europa", "latitude": 38.72, "longitude": -9.14, "hemisphere": "north"},

    # ============ ASIA (9) — Mayoría hemisferio norte ============
    {"city": "Tokio", "country": "Japón", "continent": "Asia", "latitude": 35.68, "longitude": 139.69, "hemisphere": "north"},
    {"city": "Pekín", "country": "China", "continent": "Asia", "latitude": 39.90, "longitude": 116.40, "hemisphere": "north"},
    {"city": "Nueva Delhi", "country": "India", "continent": "Asia", "latitude": 28.61, "longitude": 77.21, "hemisphere": "north"},
    {"city": "Bangkok", "country": "Tailandia", "continent": "Asia", "latitude": 13.76, "longitude": 100.50, "hemisphere": "north"},
    {"city": "Seúl", "country": "Corea del Sur", "continent": "Asia", "latitude": 37.57, "longitude": 126.98, "hemisphere": "north"},
    {"city": "Yakarta", "country": "Indonesia", "continent": "Asia", "latitude": -6.21, "longitude": 106.85, "hemisphere": "south"},
    {"city": "Ankara", "country": "Turquía", "continent": "Asia", "latitude": 39.93, "longitude": 32.86, "hemisphere": "north"},
    {"city": "Riad", "country": "Arabia Saudita", "continent": "Asia", "latitude": 24.71, "longitude": 46.68, "hemisphere": "north"},
    {"city": "Manila", "country": "Filipinas", "continent": "Asia", "latitude": 14.60, "longitude": 120.98, "hemisphere": "north"},

    # ============ ÁFRICA (9) — Mixto norte/sur ============
    {"city": "El Cairo", "country": "Egipto", "continent": "África", "latitude": 30.04, "longitude": 31.24, "hemisphere": "north"},
    {"city": "Nairobi", "country": "Kenia", "continent": "África", "latitude": -1.29, "longitude": 36.82, "hemisphere": "south"},
    {"city": "Pretoria", "country": "Sudáfrica", "continent": "África", "latitude": -25.75, "longitude": 28.19, "hemisphere": "south"},
    {"city": "Lagos", "country": "Nigeria", "continent": "África", "latitude": 6.52, "longitude": 3.38, "hemisphere": "north"},
    {"city": "Addis Abeba", "country": "Etiopía", "continent": "África", "latitude": 9.02, "longitude": 38.75, "hemisphere": "north"},
    {"city": "Argel", "country": "Argelia", "continent": "África", "latitude": 36.75, "longitude": 3.04, "hemisphere": "north"},
    {"city": "Acra", "country": "Ghana", "continent": "África", "latitude": 5.56, "longitude": -0.19, "hemisphere": "north"},
    {"city": "Kinshasa", "country": "R.D. Congo", "continent": "África", "latitude": -4.32, "longitude": 15.31, "hemisphere": "south"},
    {"city": "Rabat", "country": "Marruecos", "continent": "África", "latitude": 34.02, "longitude": -6.84, "hemisphere": "north"},

    # ============ AMÉRICA DEL NORTE (8) — Todas hemisferio norte ============
    {"city": "Washington D.C.", "country": "Estados Unidos", "continent": "América del Norte", "latitude": 38.91, "longitude": -77.04, "hemisphere": "north"},
    {"city": "Ottawa", "country": "Canadá", "continent": "América del Norte", "latitude": 45.42, "longitude": -75.70, "hemisphere": "north"},
    {"city": "Ciudad de México", "country": "México", "continent": "América del Norte", "latitude": 19.43, "longitude": -99.13, "hemisphere": "north"},
    {"city": "La Habana", "country": "Cuba", "continent": "América del Norte", "latitude": 23.11, "longitude": -82.37, "hemisphere": "north"},
    {"city": "Ciudad de Guatemala", "country": "Guatemala", "continent": "América del Norte", "latitude": 14.63, "longitude": -90.51, "hemisphere": "north"},
    {"city": "San José", "country": "Costa Rica", "continent": "América del Norte", "latitude": 9.93, "longitude": -84.08, "hemisphere": "north"},
    {"city": "Ciudad de Panamá", "country": "Panamá", "continent": "América del Norte", "latitude": 8.98, "longitude": -79.52, "hemisphere": "north"},
    {"city": "Kingston", "country": "Jamaica", "continent": "América del Norte", "latitude": 18.00, "longitude": -76.79, "hemisphere": "north"},

    # ============ AMÉRICA DEL SUR (8) — Mayoría hemisferio sur ============
    {"city": "Buenos Aires", "country": "Argentina", "continent": "América del Sur", "latitude": -34.61, "longitude": -58.38, "hemisphere": "south"},
    {"city": "Brasilia", "country": "Brasil", "continent": "América del Sur", "latitude": -15.79, "longitude": -47.88, "hemisphere": "south"},
    {"city": "Lima", "country": "Perú", "continent": "América del Sur", "latitude": -12.05, "longitude": -77.04, "hemisphere": "south"},
    {"city": "Bogotá", "country": "Colombia", "continent": "América del Sur", "latitude": 4.71, "longitude": -74.07, "hemisphere": "north"},
    {"city": "Santiago", "country": "Chile", "continent": "América del Sur", "latitude": -33.45, "longitude": -70.67, "hemisphere": "south"},
    {"city": "Montevideo", "country": "Uruguay", "continent": "América del Sur", "latitude": -34.88, "longitude": -56.16, "hemisphere": "south"},
    {"city": "Quito", "country": "Ecuador", "continent": "América del Sur", "latitude": -0.18, "longitude": -78.47, "hemisphere": "south"},
    {"city": "Caracas", "country": "Venezuela", "continent": "América del Sur", "latitude": 10.49, "longitude": -66.88, "hemisphere": "north"},

    # ============ OCEANÍA (5) — Mayoría hemisferio sur ============
    {"city": "Canberra", "country": "Australia", "continent": "Oceanía", "latitude": -35.28, "longitude": 149.13, "hemisphere": "south"},
    {"city": "Wellington", "country": "Nueva Zelanda", "continent": "Oceanía", "latitude": -41.29, "longitude": 174.78, "hemisphere": "south"},
    {"city": "Suva", "country": "Fiyi", "continent": "Oceanía", "latitude": -18.14, "longitude": 178.44, "hemisphere": "south"},
    {"city": "Port Moresby", "country": "Papúa Nueva Guinea", "continent": "Oceanía", "latitude": -6.31, "longitude": 147.15, "hemisphere": "south"},
    {"city": "Apia", "country": "Samoa", "continent": "Oceanía", "latitude": -13.83, "longitude": -171.76, "hemisphere": "south"},
]

# Resumen: 29 norte, 19 sur = 48 ciudades total
NORTH_CITIES = [c for c in CITIES if c["hemisphere"] == "north"]
SOUTH_CITIES = [c for c in CITIES if c["hemisphere"] == "south"]
