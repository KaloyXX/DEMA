# DEMA · Bybit Demo Trading : or, BTC, ETH

## Configuration locale
1. Révoquez les clés partagées dans le chat et créez une nouvelle clé API dans **Bybit Demo Trading**.
2. Lancez `python setup_local.py` pour créer `.env` depuis le modèle, sans saisie de clés dans le terminal. Ouvrez `.env` dans l'éditeur et renseignez `BYBIT_BOT_API_KEY` et `BYBIT_BOT_API_SECRET`. Le mot de passe du tableau de bord peut rester vide en local.
3. `.env` est ignoré par Git. Ne le partagez pas, ne le commitez pas et ne collez pas son contenu dans le chat.
4. Lancez `python bot.py`. En `BYBIT_ENV=demo`, le bot démarre automatiquement selon les règles de stratégie, sous réserve des limites horaires et de risque. Pour le laisser en pause, mettez `BOT_AUTO_START=false`. Le tableau est sur `http://127.0.0.1:10000` sans demande de mot de passe. La page Accueil affiche les positions DEMA ouvertes et leur PnL latent, actualisés toutes les 10 secondes; les trades clôturés restent dans Bilan/Performances. Le serveur local n'est accessible que depuis l'ordinateur.

Le dernier prix du graphique est lu sur le ticker public Bybit toutes les 2 secondes et appliqué à la bougie courante. L'historique des bougies est rechargé toutes les 20 secondes; les indicateurs sont recalculés à ce rythme. Ce n'est pas un flux WebSocket tick par tick.

## Mise en ligne sur Render
1. Utilisez les clés créées dans la section **Demo Trading** de Bybit. Elles fonctionnent avec `https://api-demo.bybit.com`, pas avec Testnet ni l'API réelle.
2. Créez une clé API Demo pour le compte bot. Les clés doivent être Demo, pas Testnet.
3. Configurez dans les variables secrètes Render `BYBIT_BOT_API_KEY`, `BYBIT_BOT_API_SECRET`, `BYBIT_ENV=demo` et `DASHBOARD_PASSWORD` (12 caractères minimum). L'authentification est obligatoire hors accès local. Ne mettez jamais les valeurs des clés dans le dépôt ou le chat.
4. Vérifiez les soldes Demo, les contrats et les permissions lecture/dérivés. Désactivez les retraits. Avec `BOT_AUTO_START=true`, le robot démarre en trading automatiquement.

## Réglages (facultatifs)
| Variable | Défaut | Rôle |
|---|---|---|
| `BYBIT_ENV` | `demo` | `demo` utilise api-demo.bybit.com; valeurs possibles : `demo`, `testnet`, `mainnet` |
| `BOT_AUTO_START` | `true` en Demo/Testnet, `false` en Mainnet | démarre ou laisse le bot en pause au lancement |
| `SYMBOL_GOLD`, `SYMBOL_BTC`, `SYMBOL_ETH` | `XAUUSDT`, `BTCUSDT`, `ETHUSDT` | contrats Bybit linéaires perpétuels USDT |
| `EPICS` | `GOLD,BTCUSD,ETHUSD` | marchés suivis |
| `DEMA_RISK_PCT` | `0.1` | risque maximal autorisé par trade, en % du solde; le bot prend le lot Bybit minimal permettant trois TP et ignore le signal si ce minimum dépasse ce risque |
| `DAILY_LOSS_PCT` | `3` | pause automatique après cette perte dans la journée |
| `TRAIL_ATR` | `1.5` | ART trailing : distance du stop en ATR H1; `2` donne plus de marge, `0` désactive |

## ART trailing
- Le worker vérifie chaque position ouverte de GOLD, BTCUSD et ETHUSD sur les comptes API bot et manuel configurés. Il ne touche qu’aux positions qui ont déjà un stop-loss.
- À chaque bougie H1 clôturée, le niveau candidat est clôture − `TRAIL_ATR × ATR(14)` pour un achat, et clôture + cette distance pour une vente. Le stop est seulement resserré, jamais desserré; le take-profit existant n’est pas modifié.
- Le worker continue quand DEMA est en pause. Il tourne dans le même processus Render que le tableau : si ce service s’arrête, le trailing cesse aussi. Le stop déjà placé sur Bybit reste toutefois actif.
- `TRAIL_ATR=0` désactive la gestion. Les changements de variable prennent effet au prochain démarrage du service.
- Les positions d’un compte manuel ne sont couvertes que si ses clés API sont configurées dans `BYBIT_MANUAL_API_KEY` et `BYBIT_MANUAL_API_SECRET`, avec les permissions de lecture et de modification des dérivés. Le service ne peut pas gérer des comptes auxquels il n’a pas accès.

## Comportement (ordres automatiques, repris de BotDEMA 5.26.0)
- Signaux d'entrée DEMA_H1, DEMA_H4 et DEMA_D1 inchangés. Un seul trade bot ouvert par symbole à la fois.
- À l'entrée : SL natif Bybit à 1,5 ATR et trois TP reduce-only à 1R, 2R et 3,5R, tailles aussi égales que possible.
- Les sorties par retournement DEMA ne sont pas exécutées : les positions sont clôturées par leurs SL/TP Bybit.
- Filtre D1 (EMA 8-89), risque 0,10 % par trade, spread sous 20 % du risque.
- Entrées de 01:00 à 20:59 GMT, pas le vendredi dès 15:00, or fermé le week-end.
- Plus d'entrée après -3 % sur le jour (pause) ou -6 % sur la semaine.
- « Fermer DEMA » ne ferme que les positions du compte bot. L'onglet Trader est désactivé tant que les clés d'un compte manuel distinct (`BYBIT_MANUAL_API_KEY` et `BYBIT_MANUAL_API_SECRET`) ne sont pas configurées; ne réutilisez jamais les clés du bot.
- L'or coté est XAUUSDT, un contrat Bybit, et non le CFD XAUUSD de cTrader.

**Différences avec BotDEMA** : un croisement D1 antérieur au démarrage n'est pas pris ; les limites de
perte repartent à zéro au redémarrage ; pas de filtre d'anomalie de spread ; un trade dont la taille
minimale dépasse le risque prévu est refusé. Non portés : rubans, rebonds, trou du soir, clôture basse.

## Onglets
- Graphique : bougies, rubans, EMA 34, supports et résistances, range, entrées et sorties, marché fermé.
- Rubans : EMA 8-89 et DEMA 6-60 en M5, M15, H1, H4 et D1 (information seulement).
- Bilan et Performances : trades fermés du compte démo sur 90 jours, swap et commission inclus.
- DEMA 6/25, rubans, rebonds et range : règles et réglages repris de BotDEMA 5.26.0.
  BotDEMA a mesuré les rebonds en H1/H4 et le range en H1 ; les autres unités ne l'ont pas été.
- 
- Les moteurs « trou du soir » et « clôture basse » ne sont pas inclus.

## Limites
- **Demo Trading par défaut.** L'adaptateur utilise `api-demo.bybit.com`; les clés Demo ne sont pas interchangeables avec Testnet ou Mainnet. Toute stratégie peut perdre en réel.
- Après un redémarrage, le robot revient en pause, le journal est effacé et la
  limite de perte du jour repart du solde actuel.
- Le stop-loss normal n'est pas garanti : un saut de prix peut donner une perte plus grande.

## Tests
`pytest` (fausse API, aucun compte nécessaire).

## Onglet Trader (ordres manuels, sous-compte séparé)
Marché, Buy/Sell Limit, Buy/Sell Stop, avec SL, TP.
Modification, fermeture et annulation. Heures en GMT.
- La pause et « Fermer DEMA » ne touchent ni vos positions ni vos ordres en attente.
- Le robot ne crée pas de Stop Limit et ne fait pas de fermeture partielle.
- L'adaptateur Bybit utilise l'API V5 Demo. Les clés API ont été partagées dans le chat : par précaution, révoquez-les et créez de nouvelles clés Demo avant de les enregistrer dans Render. Ne les renvoyez pas ici.
