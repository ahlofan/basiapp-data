# BaSiApp Citybus snapshot

GitHub downloads Citybus routes and stops from [DATA.GOV.HK](https://data.gov.hk/) twice a day. [BaSiApp](https://github.com/ahlofan/basiapp) then takes this one file instead of thousands of small requests on the phone.

Arrival times still come from Citybus’s live API.

## File the app uses

https://raw.githubusercontent.com/ahlofan/basiapp-data/main/dist/citybus.json

## Run it yourself

1. Open the **Actions** tab.
2. Choose **Citybus snapshot**.
3. Click **Run workflow**.

The first run takes several minutes. When it is green, `dist/citybus.json` is on `main`.
