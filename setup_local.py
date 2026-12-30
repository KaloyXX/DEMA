"""Crée .env depuis le modèle, sans demander ni afficher de secrets."""
from pathlib import Path
import shutil


ROOT = Path(__file__).resolve().parent
ENV_FILE = ROOT / ".env"


def secret(prompt):
    while True:
        value = getpass(prompt).strip()
        if value:
            return value
        print("Valeur obligatoire.")


def main():
    if ENV_FILE.exists():
        print(".env existe déjà; aucun changement effectué.")
        print("Modifiez-le dans l'éditeur, puis lancez python bot.py.")
        return
    template = ROOT / ".env.example"
    if not template.is_file():
        raise SystemExit("Modèle .env.example manquant.")
    shutil.copyfile(template, ENV_FILE)
    print("Modèle .env créé (fichier local ignoré par Git).")
    print("Ajoutez vos clés API Demo et le mot de passe dans .env depuis l'éditeur.")
    print("Ensuite, lancez python bot.py. Avec BYBIT_ENV=demo et BOT_AUTO_START=true, le bot démarrera automatiquement.")


if __name__ == "__main__":
    main()
