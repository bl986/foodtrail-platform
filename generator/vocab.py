"""Static vocabulary for the synthetic FoodTrail generator.

Everything here is fictional or generic. No real people, businesses,
or personal notes are used anywhere in this repo.
"""

# (city, country, currency)
CITIES = [
    ("Tokyo", "JP", "JPY"), ("Osaka", "JP", "JPY"),
    ("Bangkok", "TH", "THB"), ("Chiang Mai", "TH", "THB"),
    ("Lisbon", "PT", "EUR"), ("Porto", "PT", "EUR"),
    ("Mexico City", "MX", "MXN"), ("Oaxaca", "MX", "MXN"),
    ("Istanbul", "TR", "TRY"), ("Hanoi", "VN", "VND"),
    ("Seoul", "KR", "KRW"), ("Taipei", "TW", "TWD"),
    ("Barcelona", "ES", "EUR"), ("Marseille", "FR", "EUR"),
    ("Montréal", "CA", "CAD"), ("Naples", "IT", "EUR"),
    ("Marrakech", "MA", "MAD"), ("Lima", "PE", "PEN"),
]

COUNTRY_CUISINE = {
    "JP": "Japanese", "TH": "Thai", "PT": "Portuguese", "MX": "Mexican",
    "TR": "Turkish", "VN": "Vietnamese", "KR": "Korean", "TW": "Taiwanese",
    "ES": "Spanish", "FR": "French", "CA": "Canadian", "IT": "Italian",
    "MA": "Moroccan", "PE": "Peruvian",
}

DISHES = {
    "JP": ["tonkotsu ramen", "okonomiyaki", "tamago sando", "unagi don", "takoyaki"],
    "TH": ["pad kra pao", "khao soi", "mango sticky rice", "tom yum", "som tam"],
    "PT": ["pastel de nata", "bacalhau à brás", "francesinha", "caldo verde", "bifana"],
    "MX": ["tlayuda", "mole negro", "tacos al pastor", "chilaquiles", "tamales"],
    "TR": ["menemen", "lahmacun", "iskender kebab", "baklava", "manti"],
    "VN": ["bun cha", "pho bo", "banh mi", "cao lau", "goi cuon"],
    "KR": ["kimchi jjigae", "bibimbap", "tteokbokki", "samgyeopsal", "naengmyeon"],
    "TW": ["beef noodle soup", "lu rou fan", "scallion pancake", "oyster omelette", "bubble tea"],
    "ES": ["patatas bravas", "pan con tomate", "paella", "jamón ibérico", "crema catalana"],
    "FR": ["bouillabaisse", "socca", "ratatouille", "tarte tropézienne", "pissaladière"],
    "CA": ["poutine", "smoked meat sandwich", "bagel with cream cheese", "tourtière", "maple taffy"],
    "IT": ["pizza margherita", "sfogliatella", "spaghetti alle vongole", "ragù alla bolognese", "cuoppo"],
    "MA": ["lamb tagine", "pastilla", "harira", "msemen", "couscous"],
    "PE": ["ceviche", "lomo saltado", "aji de gallina", "anticuchos", "causa limeña"],
}

# Rough local-currency price range for one dish.
PRICE_RANGE = {
    "JPY": (400, 3500), "THB": (50, 600), "EUR": (3, 45), "MXN": (40, 600),
    "TRY": (80, 900), "VND": (30000, 250000), "KRW": (4000, 30000),
    "TWD": (60, 500), "CAD": (5, 40), "MAD": (15, 200), "PEN": (10, 90),
}

PLACE_PREFIX = ["Casa", "Little", "Golden", "Old", "Blue", "Mama's", "Uncle", "Corner", "Harbor", "Lantern", "Saffron", "Copper"]
PLACE_SUFFIX = ["Kitchen", "Noodle Bar", "Grill", "Table", "Stall", "Bistro", "Canteen", "House", "Counter", "Garden"]

TAGS = ["street food", "fine dining", "vegetarian-friendly", "late night", "market",
        "family run", "spicy", "sweet", "breakfast", "budget", "queue"]

OPENERS = [
    "{dish} at {place}: {adj}.",
    "Had the {dish} in {city}. {Adj}.",
    "{place} — the {dish} was {adj}.",
    "Tried {dish} here. {Adj}.",
]
ADJ = {
    "positive": ["outstanding", "perfectly balanced", "the best I've had this trip", "unreal for the price", "bright and comforting"],
    "neutral": ["decent", "fine but forgettable", "solid, nothing special", "okay for the price"],
    "negative": ["bland", "far too sweet for me", "greasy", "overcooked", "disappointing"],
}
DETAIL = {
    "positive": ["Spice level was just right for me.", "Loved the acidity.", "Service was warm and quick.",
                 "Would go back tomorrow.", "Portion was generous."],
    "neutral": ["Seating was cramped.", "Came at an odd hour so it was quiet.",
                "Prices are creeping up around here.", "Might try a different dish next time."],
    "negative": ["Too much sugar for my taste.", "Cilantro everywhere, which I can't stand.",
                 "Waited 45 minutes.", "Staff seemed rushed.", "Not worth the queue."],
}

SOURCES = ["grandma's card", "food blog", "my own tweak", "app", "friend"]

# (canonical qty, canonical unit, name). Units: g, ml, tbsp, tsp, cup, pinch, piece
# Deliberately no shellfish; none of this is medical or dietary advice.
BASE_RECIPES = [
    {"title": "Pad kra pao, weeknight", "cuisine": "Thai", "servings": 2,
     "ingredients": [(300, "g", "minced chicken"), (4, "piece", "garlic cloves"), (3, "piece", "bird's eye chilies"),
                     (1, "tbsp", "soy sauce"), (1, "tbsp", "dark soy sauce"), (1, "tsp", "sugar"),
                     (1, "cup", "holy basil leaves"), (2, "piece", "eggs")],
     "steps": ["Pound garlic and chilies into a rough paste.", "Fry the paste in hot oil for 30 seconds.",
               "Add chicken and sauces; stir-fry until cooked.", "Fold in basil off the heat.", "Serve with a fried egg."]},
    {"title": "Shakshuka", "cuisine": "Levantine", "servings": 2,
     "ingredients": [(4, "piece", "eggs"), (400, "g", "crushed tomatoes"), (1, "piece", "onion"),
                     (1, "piece", "red bell pepper"), (1, "tsp", "cumin"), (1, "tsp", "smoked paprika"),
                     (2, "tbsp", "olive oil"), (3, "piece", "garlic cloves")],
     "steps": ["Soften onion and pepper in oil.", "Add garlic and spices.", "Pour in tomatoes and simmer 10 minutes.",
               "Crack in eggs, cover until set."]},
    {"title": "Shortcut tonkotsu-style ramen", "cuisine": "Japanese", "servings": 2,
     "ingredients": [(200, "g", "pork belly"), (500, "ml", "chicken stock"), (2, "tbsp", "white miso"),
                     (3, "piece", "garlic cloves"), (2, "piece", "ramen noodle nests"), (2, "piece", "scallions"),
                     (2, "piece", "soft-boiled eggs")],
     "steps": ["Sear pork belly, then slice.", "Simmer stock with garlic.", "Whisk in miso off the heat.",
               "Cook noodles, assemble, top with egg and scallion."]},
    {"title": "Bun cha at home", "cuisine": "Vietnamese", "servings": 4,
     "ingredients": [(400, "g", "minced pork"), (2, "piece", "shallots"), (2, "tbsp", "lemongrass, minced"),
                     (2, "tbsp", "sugar"), (200, "g", "rice vermicelli"), (3, "tbsp", "lime juice"),
                     (2, "piece", "red chilies"), (1, "cup", "mint leaves")],
     "steps": ["Mix pork with shallot, lemongrass and half the sugar.", "Shape patties and pan-grill.",
               "Make dipping sauce with lime, sugar and chili.", "Serve over noodles with herbs."]},
    {"title": "Red lentil soup", "cuisine": "Turkish", "servings": 4,
     "ingredients": [(1, "cup", "red lentils"), (1, "piece", "onion"), (1, "piece", "carrot"),
                     (1, "tsp", "cumin"), (1, "tsp", "paprika"), (3, "tbsp", "lemon juice"),
                     (2, "tbsp", "olive oil"), (1, "tbsp", "dried mint")],
     "steps": ["Sweat onion and carrot in oil.", "Add lentils, spices and 4 cups water.", "Simmer 25 minutes, blend.",
               "Finish with lemon and mint."]},
    {"title": "Chicken adobo", "cuisine": "Filipino", "servings": 4,
     "ingredients": [(800, "g", "chicken thighs"), (60, "ml", "soy sauce"), (60, "ml", "vinegar"),
                     (6, "piece", "garlic cloves"), (2, "piece", "bay leaves"), (1, "tsp", "black pepper"),
                     (1, "tsp", "sugar")],
     "steps": ["Marinate chicken in soy, vinegar and garlic.", "Brown the chicken.",
               "Add marinade and bay leaves; simmer 30 minutes.", "Reduce the sauce and serve over rice."]},
    {"title": "Mapo tofu, mild", "cuisine": "Sichuan", "servings": 3,
     "ingredients": [(400, "g", "soft tofu"), (150, "g", "minced pork"), (2, "tbsp", "doubanjiang"),
                     (3, "piece", "garlic cloves"), (1, "tbsp", "ginger, minced"), (1, "tsp", "sichuan pepper"),
                     (2, "piece", "scallions"), (1, "tbsp", "cornstarch")],
     "steps": ["Brown pork, add doubanjiang and aromatics.", "Add water and tofu; simmer 5 minutes.",
               "Thicken with cornstarch slurry.", "Top with scallion and ground sichuan pepper."]},
    {"title": "Ginger congee", "cuisine": "Chinese", "servings": 3,
     "ingredients": [(1, "cup", "jasmine rice"), (1, "tbsp", "ginger, sliced"), (6, "cup", "chicken stock"),
                     (2, "piece", "scallions"), (1, "tbsp", "soy sauce"), (1, "tsp", "sesame oil"),
                     (3, "piece", "eggs")],
     "steps": ["Simmer rice in stock with ginger for 60 minutes.", "Stir until creamy.",
               "Top with egg, scallion, soy and sesame oil."]},
    {"title": "Aglio e olio", "cuisine": "Italian", "servings": 2,
     "ingredients": [(200, "g", "spaghetti"), (5, "piece", "garlic cloves"), (4, "tbsp", "olive oil"),
                     (1, "tsp", "chili flakes"), (2, "tbsp", "parsley"), (1, "pinch", "salt")],
     "steps": ["Boil spaghetti in well-salted water.", "Gently fry sliced garlic and chili in oil.",
               "Toss pasta with the oil and a splash of pasta water.", "Finish with parsley."]},
    {"title": "Fish ceviche bowl", "cuisine": "Peruvian", "servings": 2,
     "ingredients": [(300, "g", "firm white fish"), (4, "tbsp", "lime juice"), (1, "piece", "red onion"),
                     (1, "piece", "chili"), (1, "piece", "sweet potato"), (1, "cup", "corn kernels"),
                     (1, "pinch", "salt")],
     "steps": ["Cube fish and cure in lime juice with salt for 10 minutes.", "Roast or boil sweet potato.",
               "Toss with onion and chili.", "Serve with corn and potato."]},
]

EXTRAS = [(1, "tsp", "chili flakes"), (1, "piece", "lime wedge"), (1, "tbsp", "toasted sesame seeds"),
          (2, "tbsp", "pickled onion"), (1, "tsp", "black vinegar")]

TWEAKS = ["halved the sugar", "doubled the garlic", "swapped cilantro for scallion", "added extra chili flakes",
          "used lime instead of vinegar", "less salt, more acid", "extra 5 minutes on the heat for crispiness",
          "finished with a squeeze of lemon"]

TITLE_SUFFIX = ["", "", "", " (my version)", " v2", ", less sweet", ", extra garlic", " – travel notes"]

UNIT_STYLES = {
    "g": ["g", "grams", "gram"], "ml": ["ml", "mL", "milliliters"],
    "tbsp": ["tbsp", "tablespoon", "tablespoons", "Tbsp"], "tsp": ["tsp", "teaspoon", "teaspoons"],
    "cup": ["cup", "cups", "c"], "pinch": ["pinch", "a pinch of"], "piece": [""],
}
