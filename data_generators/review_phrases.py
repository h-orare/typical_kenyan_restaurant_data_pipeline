"""
The phrases that 03_generate_reviews.py builds reviews from. All invented: no real review
was copied. To correct the Swahili or the Sheng, change it here and run the script again.

How to read a phrase
  (a|b|c)   one of these is chosen; (a|) means "a" or nothing
  {dish}    a dish from the order                {total}  the order's total in shillings
  {was}     was / were, to match the dish        {time}   morning / afternoon / evening
  {we} {us} {our}   I, me, my for a small order; we, us, our for a larger one
  {ili} {haiku}     Swahili "it was" / "it was not", to match the dish

PHRASES[language][topic][mood][situation] is a list of phrases.
  topic      food quality, service, delivery, pricing, portion size
  mood       good or bad
  situation  what must be true of the order: the kind of dish, or the order type.
             "any" fits every order.
Kinds of dish: meal, crisp (samosas, pies, chips, pizza...), grill (steak, fish, roast chicken...),
salad, sweet (cakes, pancakes...), hot drink, cold drink. See dish_kinds() in the script.

Avoided on purpose, because the branches are real: staff names, hygiene, illness and crime.
"""

ENGLISH = {
    "food quality": {
        "good": {
            "meal": [
                "the {dish} {was} (delicious|excellent|amazing|really good|so tasty|spot on)",
                "the {dish} {was} (hot|fresh|warm) and (full of flavour|very tasty|well seasoned)",
                "(I loved|{we} really enjoyed|I can't fault|big fan of) the {dish}",
                "the food was (great|lovely|really tasty|very good|cooked perfectly)",
                "the food (tasted fresh|was full of flavour|came out hot and fresh)",
                "(probably|easily|honestly) the best {dish} I've had (in a while|in a long time|this year)",
                "whoever cooked the {dish} knows what they are doing",
                "the {dish} (never disappoints|hit the spot|tasted just right|is worth ordering again)",
                "you can taste the (quality|effort) in the {dish}",
            ],
            "crisp": [
                "the {dish} {was} (crisp and hot|crunchy on the outside, soft inside|golden and crisp)",
                "perfectly (crisp|cooked) {dish}",
            ],
            "grill": [
                "the {dish} {was} (juicy|tender|cooked just right|tender and well seasoned)",
                "(juicy|tender), well seasoned {dish}",
            ],
            "salad": [
                "the {dish} {was} (fresh|crisp and fresh|light but filling|colourful and tasty)",
                "the {dish} (had a lovely dressing|tasted really fresh|was a nice healthy choice)",
                "(I loved|{we} enjoyed|I'd happily reorder) the {dish}",
            ],
            "sweet": [
                "the {dish} {was} (soft and fresh|heavenly|a real treat|not too sweet, just how I like it)",
                "(I loved|I'm still thinking about|{we} really enjoyed|I'd come back just for) the {dish}",
                "the {dish} (tasted freshly made|made my day|hit the spot|went down very well)",
                "(soft|fresh|lovely) {dish}, (exactly what I needed|no complaints|just perfect)",
            ],
            "hot drink": [
                "the {dish} {was} (hot and well made|perfect|smooth and rich|just the right strength)",
                "(best|nicest|smoothest) {dish} I've had (in a while|this month|in ages)",
                "(I loved|I look forward to|I can't start my day without|nothing beats) the {dish}",
                "the {dish} (never disappoints|warmed me right up|was made with care|hit the spot)",
                "my drink was (hot, just as I like it|made exactly how I asked|excellent)",
            ],
            "cold drink": [
                "the {dish} {was} (cold and refreshing|so refreshing|perfect for the heat|really fresh)",
                "(I loved|{we} enjoyed|I'm hooked on|you have to try) the {dish}",
                "the {dish} (hit the spot|tasted fresh, not artificial|cooled me right down)",
                "my drink was (cold, fresh and tasty|very refreshing|mixed just right)",
            ],
        },
        "bad": {
            "meal": [
                "the {dish} {was} (cold|barely warm|stone cold|lukewarm at best)",
                "the {dish} {was} (bland|tasteless|too salty|very oily|swimming in oil)",
                "the {dish} (had no flavour|had way too much salt|needed more seasoning|tasted of nothing)",
                "the food was (cold|bland|disappointing|too salty|not well cooked|very average for this place)",
                "the {dish} (did not taste like last time|{was} nothing like what I usually get)",
                "whoever made the {dish} (forgot the seasoning|was clearly in a hurry)",
                "(I couldn't finish|I was let down by|I regret ordering|I did not enjoy) the {dish}",
            ],
            "crisp": [
                "the {dish} {was} (soggy|limp and greasy|soft instead of crisp|cold and rubbery)",
                "soggy {dish}, (not nice at all|really disappointing|what a shame)",
            ],
            "grill": [
                "the {dish} {was} (dry|overcooked|tough|dry and chewy|hard to chew)",
                "(dry|overcooked|chewy) {dish}, (not nice at all|very disappointing|I left half of it)",
            ],
            "salad": [
                "the {dish} {was} (limp|drowning in dressing|bland|watery|warm for some reason)",
                "the {dish} (had almost no dressing|tasted of nothing|looked thrown together)",
                "(I was let down by|I couldn't finish|I did not enjoy) the {dish}",
            ],
            "sweet": [
                "the {dish} {was} (dry|far too sweet|hard|dry and crumbly|a bit burnt)",
                "the {dish} (tasted mostly of sugar|had no flavour|looked much better than {it} tasted)",
                "(I was let down by|I couldn't finish|I did not enjoy) the {dish}",
            ],
            "hot drink": [
                "the {dish} {was} (lukewarm|weak and watery|burnt and bitter|cold by the first sip|too milky)",
                "the {dish} (tasted like hot water|tasted burnt|had no flavour|was not made properly)",
                "(I was let down by|I couldn't finish|I had to leave) the {dish}",
                "my drink was (barely warm|far too weak|way too sweet|nothing like the usual)",
            ],
            "cold drink": [
                "the {dish} {was} (warm|watery|far too sweet|mostly ice|flat and tasteless)",
                "the {dish} (tasted like sugar water|had no flavour|tasted watered down)",
                "(I was let down by|I couldn't finish|I did not enjoy) the {dish}",
                "my drink was (not even cold|too sweet to finish|watered down)",
            ],
        },
    },
    "service": {
        "good": {
            "Dine-in": [
                "the (staff|waiters|team) (were|are) (friendly|so welcoming|very attentive|polite and quick)",
                "{our} (waiter|waitress) was (lovely|very kind|attentive|patient with all my questions)",
                "(quick|excellent|friendly|top notch|warm) service",
                "{we} got served (in no time|quickly|within minutes|with a smile)",
                "the service was (excellent|fast|on point|better than I expected)",
                "they (checked on {us} often|seated {us} right away|made {us} feel at home)",
            ],
            "Takeaway": [
                "the (staff|people) at the counter were (friendly|quick|very helpful|cheerful)",
                "my order was ready (in minutes|when they said it would be|faster than I expected)",
                "(quick|friendly|efficient) service at the counter",
                "the line moved (fast|quickly), I was out in (five|ten) minutes",
                "they (got my order right first time|served me with a smile|were quick even in a rush)",
            ],
            "Delivery": [
                "they followed my (note|instructions) (exactly|to the letter|perfectly)",
                "I called the branch to change something and they (sorted it quickly|were very helpful)",
                "customer service (was helpful when I called|picked up right away|was polite on the phone)",
            ],
        },
        "bad": {
            "Dine-in": [
                "the service was (slow|painfully slow|terrible|poor|not up to standard)",
                "{we} waited (30|40|45|50) minutes (to be served|just to order|for {our} order to come out)",
                "it took (ages|forever|almost an hour) to get (served|a menu|the bill)",
                "{our} waiter (forgot {us}|disappeared|was rude|got the order wrong|seemed annoyed)",
                "nobody (came to {our} table|seemed to care|checked on {us} even once)",
                "I had to (ask three times for the bill|wave for ages to get attention|repeat my order twice)",
                "the staff (ignored {us}|were too busy chatting|looked uninterested|were not welcoming)",
            ],
            "Takeaway": [
                "I waited (25|30|40) minutes for a (simple takeaway|small order|quick pickup)",
                "the line (barely moved|was not moving at all), with only one person serving",
                "the staff at the counter (were rude|ignored me|did not seem to care|were chatting away)",
                "they (called the wrong name twice|forgot my order until I asked|mixed up my order)",
                "(slow|very slow|disorganised|poor) service at the counter",
            ],
            "Delivery": [
                "I called the branch (twice|three times|several times) and nobody picked up",
                "they (ignored|did not read|completely missed) the (note|instructions) on my order",
                "customer service (was rude on the phone|never called me back|did not want to help)",
            ],
        },
    },
    "delivery": {
        "good": {"Delivery": [
            "delivery was (fast|super quick|right on time|quicker than the app said)",
            "the rider was (polite|friendly|quick|very professional)",
            "my order (arrived early|came in under 30 minutes|got here faster than expected)",
            "everything arrived (well packed|neatly packed|in one piece|with nothing spilled)",
            "the rider (called when close|found my place easily|kept me updated)",
        ]},
        "bad": {"Delivery": [
            "the delivery (took two hours|was over an hour late|took forever|was very late)",
            "the rider (got lost|took a very long time|went to the wrong address|was rude on the phone)",
            "I waited (90 minutes|almost two hours|more than an hour) for the (rider|delivery)",
            "the rider (would not come up to my door|refused to come to the gate|kept saying five minutes)",
            "my order arrived (spilled in the bag|squashed|leaking everywhere|badly packed)",
            "(late delivery|very slow delivery|delivery was a mess), and no (call|update|apology)",
        ]},
    },
    "pricing": {
        "good": {"any": [
            "(good|great|excellent) value for money",
            "the prices are (fair|reasonable|okay for what you get)",
            "KES {total} (well spent|was a fair price|felt reasonable for what {we} got)",
            "(worth every shilling|worth the price|fairly priced)",
            "I expected to pay more (for this quality|than KES {total})",
        ]},
        "bad": {"any": [
            "KES {total} is (too much|a lot|steep|hard to justify) for (this|what {we} got)",
            "(overpriced|way overpriced|too expensive) for what (it is|you get)",
            "the prices are (too high|crazy|hard to justify|not friendly at all)",
            "I paid {total} bob and (it was not worth it|felt overcharged|regretted it)",
            "not worth the (money|price)",
            "you can get the same (for half the price|much cheaper) (elsewhere|down the road)",
        ]},
    },
    "portion size": {
        "good": {
            "meal": [
                "the portion was (huge|generous|very filling|big enough to share)",
                "(generous|big|filling) portions",
                "the {dish} left me (completely full|too full to move|very satisfied)",
                "I could not finish it all, (there was so much|they serve plenty)",
            ],
            "salad": ["the {dish} {was} (huge|surprisingly filling|a proper big portion)", "the portion was (generous|bigger than I expected)"],
            "sweet": ["the {dish} {was} (a generous size|big enough for two)",
                      "(good|generous) portion too", "the portion was bigger than I expected"],
            "drink": ["the {dish} {was} (a generous size|filled to the top)",
                      "they don't cheat you on the size of the {dish}",
                      "the cup was (full to the top|bigger than I expected)", "you get a (good|generous) size"],
        },
        "bad": {
            "meal": [
                "the portion was (tiny|too small|smaller than I expected|meant for a child)",
                "(tiny|very small|laughably small) portion of {dish}",
                "I was still hungry after (finishing|the {dish})",
                "the {dish} {was} (so small|half the size I expected|gone in three bites)",
                "they are (stingy|too mean) with the portions",
            ],
            "salad": ["the {dish} {was} (tiny|mostly an empty bowl|far too small to fill anyone)",
                      "I was still hungry after the {dish}",
                      "the portion was (tiny|far too small|smaller than I expected)"],
            "sweet": ["the {dish} {was} (tiny|smaller than in the photo|gone in two bites)",
                      "the portion was (tiny|smaller than I expected|two bites at most)"],
            "drink": ["the {dish} {was} (half empty|only half full|tiny|gone in three sips)",
                      "they gave me (a tiny amount of|barely half a cup of) {dish}",
                      "the cup was (only half full|not even full|tiny)"],
        },
    },
}

SWAHILI = {
    "food quality": {
        "good": {
            "meal": [
                "chakula kilikuwa kitamu (sana|mno|kweli)",
                "{dish} {ili} tamu (sana|mno|kweli)",
                "chakula kilikuwa moto na (kitamu|chenye ladha nzuri)",
                "chakula kimepikwa (vizuri|kwa ustadi)",
                "(nilifurahia|nilipenda|nimependa) {dish} (sana|)",
                "ladha ya {dish} (ni nzuri sana|ilinifurahisha|ilikuwa nzuri mno)",
            ],
            "salad": ["{dish} {ili} (safi|tamu) na yenye afya", "(nilifurahia|nilipenda) {dish} (sana|)"],
            "sweet": ["{dish} {ili} laini na tamu (sana|)", "(nilifurahia|nilipenda|nimependa) {dish} (sana|)"],
            "hot drink": ["{dish} {ili} moto na tamu (sana|)", "kinywaji kilikuwa (kizuri|kitamu) sana",
                          "(nilifurahia|napenda) {dish} (sana|yao)"],
            "cold drink": ["{dish} {ili} baridi na tamu (sana|)", "kinywaji kiliniburudisha (sana|)",
                           "(nilifurahia|napenda) {dish} (sana|yao)"],
        },
        "bad": {
            "meal": [
                "chakula kilikuwa (baridi|kimepoa) (kabisa|)",
                "{dish} {ili} (baridi|na chumvi nyingi|na mafuta mengi mno)",
                "{dish} {haiku} na ladha (yoyote|)",
                "chakula hakikuwa (na ladha|kitamu|kimepikwa vizuri)",
                "chumvi ilikuwa nyingi (mno|sana) kwenye {dish}",
                "sikufurahia {dish} (hata kidogo|kabisa)",
            ],
            "grill": ["{dish} {ili} (kavu|ngumu|kavu na ngumu) (sana|)"],
            "salad": ["{dish} {haiku} na ladha (yoyote|)", "sikufurahia {dish} (hata kidogo|kabisa)"],
            "sweet": ["{dish} {ili} (kavu|ngumu|na sukari nyingi) (sana|mno)", "sikufurahia {dish} (kabisa|)"],
            "hot drink": ["{dish} {ili} (baridi|vuguvugu|na maji mengi)", "{dish} {haiku} (moto|na ladha)",
                          "kinywaji kilikuwa (vuguvugu|kimepoa)"],
            "cold drink": ["{dish} {ili} na (sukari nyingi|maji mengi)",
                           "{dish} {haiku} (baridi|na ladha)", "sikufurahia {dish} (kabisa|)"],
        },
    },
    "service": {
        "good": {
            "Dine-in": [
                "wahudumu (walikuwa|ni) (wakarimu|wachangamfu|wastaarabu) (sana|)",
                "huduma ilikuwa (nzuri sana|ya haraka|bora)",
                "nilihudumiwa (haraka|vizuri|kwa heshima)",
                "wahudumu walinikaribisha (vizuri|kwa tabasamu)",
            ],
            "Takeaway": [
                "nilihudumiwa (haraka|vizuri) kwenye kaunta",
                "oda yangu ilikuwa tayari (haraka|kwa dakika chache)",
                "wahudumu wa kaunta ni (wakarimu|wachangamfu)",
            ],
            "Delivery": [
                "walifuata maelekezo yangu (yote|vizuri)",
                "nilipiga simu na (walinisaidia haraka|walinijibu kwa heshima)",
            ],
        },
        "bad": {
            "Dine-in": [
                "huduma ilikuwa (ya polepole|mbaya|duni) (sana|mno)",
                "nilisubiri (dakika arobaini|karibu saa moja|muda mrefu) (kabla ya kuhudumiwa|bila kuhudumiwa)",
                "wahudumu (hawakunijali|hawakuwa wakarimu|walikuwa wakali)",
                "mhudumu (alisahau oda yangu|alileta oda isiyo yangu)",
                "ilibidi nimwite mhudumu mara (mbili|tatu|kadhaa)",
            ],
            "Takeaway": [
                "foleni (ilikuwa ndefu|haikusonga), na mhudumu alikuwa mmoja tu",
                "nilisubiri oda yangu kwa (dakika arobaini|nusu saa|muda mrefu)",
                "wahudumu wa kaunta (hawakunijali|walikuwa wakali)",
            ],
            "Delivery": [
                "nilipiga simu mara (mbili|tatu|kadhaa) na hakuna aliyepokea",
                "hawakufuata maelekezo (yangu|niliyoandika)",
            ],
        },
    },
    "delivery": {
        "good": {"Delivery": [
            "oda ilifika (haraka|kwa wakati|mapema kuliko nilivyotarajia)",
            "dereva wa pikipiki alikuwa (mstaarabu|mkarimu|wa haraka)",
            "oda ilifika ikiwa imefungwa vizuri",
        ]},
        "bad": {"Delivery": [
            "oda ilichelewa (sana|mno|kwa zaidi ya saa moja)",
            "dereva wa pikipiki alichelewa (sana|mno) (bila kupiga simu|na hakuomba msamaha)",
            "nilisubiri (saa mbili|saa moja na nusu|zaidi ya saa moja) kabla oda ifike",
            "oda ilifika ikiwa (imemwagika|imefungwa vibaya)",
        ]},
    },
    "pricing": {
        "good": {"any": [
            "bei ni (nafuu|nzuri|ya haki)", "bei inaendana na ubora",
            "shilingi {total} (ni bei nzuri|hazikupotea bure)",
        ]},
        "bad": {"any": [
            "bei (ni ghali|iko juu) (sana|mno)",
            "shilingi {total} ni pesa nyingi (mno|sana) kwa oda hii",
            "bei hailingani na (ubora|nilichopata)",
        ]},
    },
    "portion size": {
        "good": {
            "meal": ["chakula kilikuwa kingi (sana|cha kutosha)", "nilishiba (kabisa|vizuri)"],
            "salad": ["nilishiba (kabisa|vizuri)"],
            "sweet": ["{dish} {ili} kubwa ya kutosha", "kipimo (ni|kilikuwa) (kizuri|kikubwa)"],
            "drink": ["kinywaji kilikuwa kingi (cha kutosha|)"],
        },
        "bad": {
            "meal": ["chakula kilikuwa kidogo (sana|mno)", "sikushiba (kabisa|hata kidogo)",
                     "kipimo cha {dish} kilikuwa kidogo (sana|mno)"],
            "salad": ["kipimo cha {dish} kilikuwa kidogo (sana|mno)", "sikushiba (kabisa|hata kidogo)"],
            "sweet": ["{dish} {ili} ndogo (sana|mno)", "kipimo kilikuwa kidogo (sana|mno)"],
            "drink": ["kinywaji kilikuwa kidogo (sana|mno)", "waliniletea {dish} nusu kikombe"],
        },
    },
}

# Sheng, and the mix of Swahili and English that many Kenyans write.
SHENG = {
    "food quality": {
        "good": {
            "meal": [
                "food ilikuwa (poa|fiti|tamu) (sana|mbaya|)",
                "chakula ilikuwa (poa sana|fiti|noma)",
                "hiyo {dish} (iliweza|ilibamba|ni noma|imeweza) (sana|)",
                "{dish} {ili} (tamu mbaya|fiti sana|on point)",
                "(nimeenjoy|nilienjoy) {dish} (sana|mbaya|)",
                "{dish} ya hapa (inabamba|ni noma|haijawahi niangusha)",
            ],
            "salad": ["{dish} {ili} (fresh|fiti|poa) sana", "(nimeenjoy|nilienjoy) {dish} (sana|)"],
            "sweet": ["{dish} {ili} (soft na tamu|tamu mbaya|fiti sana)", "hiyo {dish} (iliweza|ilibamba) (sana|)"],
            "hot drink": ["{dish} {ili} (moto na tamu|fiti|poa) sana", "hiyo {dish} (iliweza|ilibamba|iliniamsha)",
                          "{dish} ya hapa (inabamba|ni noma)"],
            "cold drink": ["{dish} {ili} (baridi na tamu|fiti|refreshing) sana", "hiyo {dish} (iliweza|ilibamba) (sana|)",
                           "{dish} ya hapa (inabamba|ni noma)"],
        },
        "bad": {
            "meal": [
                "food ilikuwa (baridi|imepoa|bila taste) (kabisa|)",
                "{dish} {haiku} (fiti|na taste|poa) (kabisa|)",
                "{dish} {ili} (cold|baridi|na mafuta mob|na chumvi mob)",
                "hiyo {dish} (ilinidisappoint|haikubamba|iliniangusha) (sana|)",
                "chakula ilikuwa (cold|imepoa|bila ladha) kabisa",
            ],
            "crisp": ["{dish} {ili} (soggy|soft badala ya crunchy)"],
            "grill": ["{dish} {ili} (dry|ngumu|overcooked) (sana|mbaya|)"],
            "salad": ["{dish} {haiku} (fresh|na taste)", "hiyo {dish} (haikubamba|iliniangusha)"],
            "sweet": ["{dish} {ili} (dry|na sugar mob|ngumu) (sana|)", "hiyo {dish} (haikubamba|iliniangusha)"],
            "hot drink": ["{dish} {ili} (cold|imepoa|kama maji)", "hiyo {dish} (haikubamba|iliniangusha)"],
            "cold drink": ["{dish} {ili} (kama maji|na sugar mob)", "{dish} {haiku} (cold|na taste)",
                           "hiyo {dish} (haikubamba|iliniangusha)"],
        },
    },
    "service": {
        "good": {
            "Dine-in": [
                "service (ilikuwa|ni) (fast|poa|top|fiti) (sana|)",
                "waiters (wako|walikuwa) (fiti|poa|friendly) (sana|)",
                "niliserviwa (chap chap|poa sana|na roho safi)",
            ],
            "Takeaway": [
                "(niliserviwa|takeaway ilikuwa ready) chap chap",
                "watu wa counter wako (poa|friendly|fiti) (sana|)",
                "line ilimove (fast|chap chap)",
            ],
            "Delivery": [
                "walifuata instructions zangu (zote|poa)",
                "nilicall wakanisort (chap chap|poa)",
            ],
        },
        "bad": {
            "Dine-in": [
                "service (ilikuwa slow|slow) (sana|mbaya)",
                "nilingoja (40 minutes|ka lisaa|half hour) ndio niserviwe",
                "waiter (alinisahau kabisa|alinilenga|alileta order ingine)",
                "waiters (walinilenga|wako na madharau|walikuwa busy na stori)",
                "kupata waiter ilikuwa (kazi|ngumu mbaya)",
            ],
            "Takeaway": [
                "line (haikuwa inamove|ilikuwa refu mbaya), na mtu wa kuserve ni mmoja",
                "nilingoja takeaway (40 minutes|ka half hour|ka lisaa)",
                "watu wa counter (walinilenga|wako na madharau|walikuwa busy na stori)",
            ],
            "Delivery": [
                "nilicall (mara tatu|kadhaa|twice) na hakuna mtu alishika",
                "hawakufuata instructions (zangu|nilizoandika)",
            ],
        },
    },
    "delivery": {
        "good": {"Delivery": [
            "delivery ilikuwa (fast|chap chap|on time) (sana|)",
            "rider (alikuja chap chap|alikuwa mpoa|alikuwa fiti sana)",
            "order ilifika (mapema|poa|on time)",
        ]},
        "bad": {"Delivery": [
            "delivery (ilichukua two hours|ilichelewa mbaya|ilikuwa slow sana)",
            "rider (alipotea|alichelewa mbaya|alikuwa na madharau) (manze|)",
            "nilingoja rider (ka two hours|zaidi ya lisaa|hadi nikachoka)",
            "order ilifika (imemwagika|ikiwa imepondeka)",
        ]},
    },
    "pricing": {
        "good": {"any": [
            "bei (iko|ni) (poa|fiti|sawa) (sana|)", "value for money (kabisa|)",
            "{total} bob (ni sawa kabisa|haikuniuma)",
        ]},
        "bad": {"any": [
            "bei iko juu (mbaya|sana|manze)", "bei ni ya wadosi",
            "{total} bob ni doo mob kwa hii order",
            "hiyo bei (haimake sense|ni ya kuumiza)",
        ]},
    },
    "portion size": {
        "good": {
            "meal": ["portion ni (mob|kubwa) (sana|)", "nilishiba (mbaya|proper|hadi nikashindwa kumaliza)"],
            "salad": ["portion ni (mob|kubwa) (sana|)"],
            "sweet": ["{dish} {ili} kubwa (sana|proper)", "portion ni (mob|kubwa|poa)"],
            "drink": ["walinijazia {dish} (hadi juu|proper)", "cup ilikuwa imejaa (hadi juu|proper)"],
        },
        "bad": {
            "meal": ["portion ilikuwa (kidogo|ya mtoi)", "portion ni kidogo (mbaya|sana)",
                     "sikushiba (hata kidogo|ata)", "portion ya {dish} ni ya mtoi"],
            "salad": ["portion ya {dish} ni (ya mtoi|kidogo sana)", "portion ni kidogo (sana|mbaya)"],
            "sweet": ["{dish} {ili} (kadogo|ndogo mbaya)", "portion ni (ya mtoi|kidogo sana)"],
            "drink": ["walinipea {dish} nusu cup", "cup ilikuwa (nusu tu|haijajaa)", "{dish} {ili} kidogo (sana|mbaya)"],
        },
    },
}

PHRASES = {"English": ENGLISH, "Swahili": SWAHILI, "Sheng": SHENG}

# Reviews with no strong opinion, all 3 stars. "food" needs a meal in the order.
NEUTRAL = {
    "English": {
        "food": ["the food was (okay|average|alright), (nothing special|nothing to write about|that's all)",
                 "the food was (decent|acceptable|fine), like (any other place|most places)"],
        "any": ["the {dish} {was} (okay|average|alright|decent|fine)(, nothing more|, nothing special|)",
                "it was (an ordinary|an average|a standard|a normal) (visit|experience|order)",
                "(not bad, not great|neither good nor bad|just okay|about average|so-so)",
                "(I have no strong feelings about|not much to say about|nothing stood out about) the {dish}",
                "about what I expected, (no more, no less|nothing extra)"],
    },
    "Swahili": {
        "food": ["chakula kilikuwa cha (kawaida|wastani) (tu|)"],
        "any": ["(si mbaya, si nzuri sana|ni ya kawaida tu|hakuna cha ajabu)", "{dish} {ili} wastani tu",
                "nilipata nilichotarajia, (hakuna zaidi|basi)"],
    },
    "Sheng": {
        "food": ["food (ilikuwa|ni) (average|sawa) tu"],
        "any": ["(ilikuwa tu sawa|ni ya kawaida tu|si mbaya, lakini si wow)", "{dish} {ili} (average|sawa) tu",
                "hakuna kitu ya kuandikia home"],
    },
}

# Reviews of cancelled orders. The topic is delivery for a delivery, otherwise service.
CANCELLED = {
    "English": {
        "Delivery": ["waited (an hour|over an hour|45 minutes) for the rider, then the order was cancelled",
                     "my order was cancelled because (no rider was found|the rider never turned up)",
                     "no rider came and my {dish} got cancelled",
                     "the delivery never came, they (just|simply) cancelled it"],
        "other": ["they cancelled my order after (20|30|40) minutes of waiting",
                  "I waited (half an hour|ages) only to be told the {dish} {was} not available, so I cancelled",
                  "nobody told me my order had been cancelled until I asked",
                  "I cancelled because the service was (too slow|far too slow|going nowhere)"],
    },
    "Swahili": {
        "Delivery": ["nilisubiri (saa moja|zaidi ya saa moja) kisha oda ikafutwa kwa sababu (hakukuwa na dereva|dereva hakufika)",
                     "oda yangu ilifutwa (bila maelezo|bila sababu), dereva hakufika kamwe",
                     "nilisubiri (sana|muda mrefu) lakini oda ikafutwa"],
        "other": ["nilisubiri (nusu saa|dakika arobaini) kisha wakafuta oda yangu",
                  "nilifuta oda kwa sababu huduma ilikuwa ya polepole (mno|sana)"],
    },
    "Sheng": {
        "Delivery": ["nilingoja rider (ka lisaa|one hour), alafu order ikacanceliwa",
                     "order ilicanceliwa juu (rider hakushow up|hakukuwa na rider)"],
        "other": ["nilingoja (half hour|ka 40 minutes) alafu wakacancel order yangu",
                  "nilicancel order juu service ilikuwa slow (mbaya|sana)"],
    },
}

# First sentences that only state a fact. "ordered in" is for deliveries.
OPENERS = {
    "English": {
        "visit": ["(Stopped by|Passed by|Popped in|Dropped in) (in the {time}|one {time})",
                  "(Came|Went) here in the {time}",
                  "Ordered the {dish}", "Had the {dish}", "I went for the {dish}"],
        "ordered in": ["Ordered (in the {time}|online|from home|to the office)", "Ordered the {dish}",
                       "Got the {dish} delivered", "{time} order"],
    },
    "Swahili": {
        "visit": ["Nilipita hapa {time}", "Niliagiza {dish}"],
        "ordered in": ["Niliagiza {time}", "Niliagiza {dish}"],
    },
    "Sheng": {
        "visit": ["Nilipitia hapo {time}", "Niliorder {dish}"],
        "ordered in": ["Niliorder {time}", "Niliorder {dish}"],
    },
}

# Last sentences. The key is the rating; 3 stars gets none, because it would tilt the review.
CLOSERS = {
    "English": {
        5: ["(Will|I'll) (definitely|surely|gladly) be back", "Highly recommend(ed|)", "Keep it up", "Five stars from me",
            "Thank you, team", "(Already planning my next order|My go-to place|Always a pleasure)", "Loved it"],
        4: ["(Good|Solid|Nice) overall", "(I'd|I would) order again", "Would recommend", "Happy with this one"],
        2: ["(I expected better|Expected more from this place)", "Please (improve|do better|fix this)",
            "(Not impressed|Disappointed)", "I'll think twice next time"],
        1: ["(Never again|Not coming back|I won't be ordering again)", "(Very|So|Really) disappointed",
            "Terrible experience", "(Do better, guys|Avoid)", "(What a waste|Total let-down)"],
    },
    "Swahili": {
        5: ["Nitarudi (tena|hivi karibuni)", "Asanteni sana", "Hongera (team|kwa kazi nzuri)", "Napendekeza kwa kila mtu"],
        4: ["Nitarudi tena", "Kwa jumla, (nimeridhika|ni vizuri)"],
        2: ["Nilitarajia bora zaidi", "Tafadhali (jitahidini zaidi|rekebisheni)", "Sikuridhika"],
        1: ["Sitarudi (tena|kamwe)", "Nimesikitika sana", "Sipendekezi kabisa"],
    },
    "Sheng": {
        5: ["Nitarudi tu", "Big up (team|kwa team)", "Mko (fiti|juu)", "Endeleeni hivo"],
        4: ["Nitarudi tu", "Overall (iko fiti|niko sawa)"],
        2: ["Mjipange (bana|)", "Nilikuwa naexpect better", "Mnaeza do better"],
        1: ["Siwezi rudi (hapo|tena)", "Hapana, siwezi recommend", "Mjipange", "Never again (manze|)"],
    },
}

AND = {"English": " and ", "Swahili": " na ", "Sheng": " na "}
BUT = {"English": [" but ", ", but ", ". However, ", ". My only problem: ", ", though "],
       "Swahili": [" lakini ", ", lakini ", ", ila "],
       "Sheng": [" but ", " lakini ", ", ila ", ", shida ni "]}
TIMES = {"English": ["morning", "afternoon", "evening"], "Swahili": ["asubuhi", "mchana", "jioni"],
         "Sheng": ["asubuhi", "mchana", "jioni"]}
