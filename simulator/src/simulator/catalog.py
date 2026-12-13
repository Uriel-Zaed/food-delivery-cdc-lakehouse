"""Static reference data: the city, its zones and what restaurants cook."""

from __future__ import annotations

# A fictional delivery market laid over Amsterdam's districts (real coordinates make the
# Phase 5 map look right).
CITY = "Amsterdam"
ZONES: list[tuple[str, float, float]] = [
    ("Centrum", 52.3728, 4.8936),
    ("Jordaan", 52.3747, 4.8800),
    ("De Pijp", 52.3533, 4.8936),
    ("Oost", 52.3600, 4.9270),
    ("West", 52.3780, 4.8600),
    ("Noord", 52.3990, 4.9180),
    ("Zuid", 52.3400, 4.8700),
    ("Nieuw-West", 52.3640, 4.8100),
]

# fmt: off
# cuisine -> (dish, category, base price in cents)
DISHES: dict[str, list[tuple[str, str, int]]] = {
    "pizza": [
        ("Margherita", "main", 1150), ("Diavola", "main", 1350), ("Quattro Formaggi", "main", 1450),
        ("Funghi", "main", 1250), ("Calzone", "main", 1400), ("Marinara", "main", 1000),
        ("Burrata Salad", "starter", 950), ("Garlic Bread", "starter", 550),
        ("Tiramisu", "dessert", 650), ("Panna Cotta", "dessert", 600),
    ],
    "sushi": [
        ("Salmon Nigiri", "main", 650), ("Tuna Roll", "main", 900), ("Dragon Roll", "main", 1500),
        ("California Roll", "main", 1050), ("Chirashi Bowl", "main", 1850), ("Ebi Tempura", "main", 1250),
        ("Miso Soup", "starter", 400), ("Edamame", "starter", 450), ("Gyoza", "starter", 700),
        ("Mochi", "dessert", 550),
    ],
    "burgers": [
        ("Classic Burger", "main", 1295), ("Cheeseburger", "main", 1395), ("Bacon Burger", "main", 1495),
        ("Veggie Burger", "main", 1295), ("Chicken Burger", "main", 1345), ("Double Smash", "main", 1595),
        ("Fries", "side", 450), ("Onion Rings", "side", 550), ("Coleslaw", "side", 350),
        ("Brownie", "dessert", 500),
    ],
    "indian": [
        ("Butter Chicken", "main", 1650), ("Lamb Rogan Josh", "main", 1850), ("Palak Paneer", "main", 1450),
        ("Chana Masala", "main", 1250), ("Chicken Biryani", "main", 1750), ("Dal Tadka", "main", 1150),
        ("Samosa", "starter", 600), ("Garlic Naan", "side", 400), ("Basmati Rice", "side", 350),
        ("Mango Lassi", "drink", 450),
    ],
    "thai": [
        ("Pad Thai", "main", 1450), ("Green Curry", "main", 1550), ("Red Curry", "main", 1550),
        ("Massaman Curry", "main", 1650), ("Tom Yum Soup", "starter", 800), ("Spring Rolls", "starter", 650),
        ("Papaya Salad", "starter", 850), ("Sticky Rice", "side", 350), ("Mango Sticky Rice", "dessert", 650),
        ("Thai Iced Tea", "drink", 450),
    ],
    "mexican": [
        ("Beef Burrito", "main", 1350), ("Chicken Tacos", "main", 1250), ("Veggie Quesadilla", "main", 1150),
        ("Carnitas Bowl", "main", 1450), ("Enchiladas", "main", 1400), ("Nachos", "starter", 900),
        ("Guacamole & Chips", "starter", 750), ("Elote", "side", 550), ("Churros", "dessert", 550),
        ("Horchata", "drink", 400),
    ],
    "middle_eastern": [
        ("Chicken Shawarma", "main", 1250), ("Falafel Plate", "main", 1150), ("Lamb Kofta", "main", 1550),
        ("Sabich", "main", 1050), ("Mixed Grill", "main", 1950), ("Hummus", "starter", 650),
        ("Tabbouleh", "starter", 600), ("Fattoush", "starter", 650), ("Baklava", "dessert", 500),
        ("Mint Lemonade", "drink", 400),
    ],
    "poke": [
        ("Salmon Poke", "main", 1450), ("Tuna Poke", "main", 1550), ("Tofu Poke", "main", 1250),
        ("Shrimp Poke", "main", 1500), ("Chicken Teriyaki Bowl", "main", 1350), ("Seaweed Salad", "side", 450),
        ("Edamame", "side", 450), ("Miso Soup", "starter", 400), ("Matcha Cheesecake", "dessert", 600),
        ("Kombucha", "drink", 450),
    ],
}

DRINKS: list[tuple[str, str, int]] = [
    ("Cola", "drink", 300), ("Sparkling Water", "drink", 275), ("Lemon Iced Tea", "drink", 325),
]

NAME_PATTERNS: dict[str, list[str]] = {
    "pizza": ["{n}'s Pizzeria", "Forno {n}", "Pizza {n}"],
    "sushi": ["Sushi {n}", "{n} Sushi Bar", "Kaiten {n}"],
    "burgers": ["{n} Burgers", "Burger Club {n}", "{n}'s Grill"],
    "indian": ["{n} Tandoor", "Spice of {n}", "{n} Curry House"],
    "thai": ["Thai {n}", "{n} Noodle Bar", "Bangkok {n}"],
    "mexican": ["Taqueria {n}", "{n} Cantina", "El {n}"],
    "middle_eastern": ["{n} Grill", "Falafel {n}", "{n} Kitchen"],
    "poke": ["Poke {n}", "{n} Bowls", "Aloha {n}"],
}

VEHICLES: list[tuple[str, float]] = [("bicycle", 0.6), ("scooter", 0.3), ("car", 0.1)]

# Share of peak order demand per local hour (0-23). Lunch and dinner peaks.
DEMAND_CURVE: list[float] = [
    0.06, 0.04, 0.02, 0.02, 0.02, 0.04, 0.08, 0.15, 0.20, 0.22, 0.30, 0.60,
    1.00, 0.85, 0.45, 0.30, 0.35, 0.60, 0.95, 1.00, 0.75, 0.45, 0.25, 0.12,
]
# fmt: on
