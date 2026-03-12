import asyncio
from contextlib import asynccontextmanager
import requests
import time
import csv
import json
from datetime import datetime,timedelta


@asynccontextmanager
async def tickers(filename):
    f = await asyncio.to_thread(open, filename, 'r', encoding='utf-8')
    try:
        yield f
    finally:
        await asyncio.to_thread(f.close)


user_agent_key = "User-Agent"
user_agent_value = "Mozilla/5.0"


async def request_json(url: str) -> tuple[str, dict]:
    path = url.split("//", 1)[1]
    host = "iss.moex.com"
    request_path = f"/{path.split('/', 1)[1]}"

    reader, writer = await asyncio.open_connection(host, 443, ssl=True)

    request = f"GET {request_path} HTTP/1.1\r\n" \
              f"Host: {host}\r\n" \
              f"Accept: application/json\r\n" \
              f"{user_agent_key}: {user_agent_value}\r\n" \
              f"Connection: close\r\n" \
              f"\r\n"

    writer.write(request.encode())
    await writer.drain()

    headers = b""
    while True:
        line = await reader.readline()
        headers += line
        if line == b"\r\n":
            break
    if b"HTTP/1.1 200 OK" not in headers:
        print(f"Ошибка при получении ответа от {url}")
        return url, {}

    body = b""
    while True:
        chunk = await reader.read(4096)
        if not chunk:
            break
        body += chunk

    parts = body.split(b"\r\n")
    json_body = parts[1] if len(parts) > 1 else body  # костыль, если в теле ответа нет информации о size
    json_data = json.loads(json_body)


    return url, json_data


async def data(ticker):
    url_dates =f"http://iss.moex.com/iss/history/engines/stock/markets/shares/boards/TQBR/securities/{ticker}/dates.json"
    url_prices = f"http://iss.moex.com/iss/history/engines/stock/markets/shares/boards/TQBR/securities/{ticker}.json"

    # Get dates
    _, dates = await request_json(url_dates)


    format_code = "%Y-%m-%d"
    start_data = datetime.strptime(dates["dates"]["data"][0][0],format_code).date()
    end_data = datetime.strptime(dates["dates"]["data"][0][1],format_code).date()


    #Get prices
    tasks = []
    delta = timedelta(days = 100)
    num_chunk = int((end_data-start_data)/delta)
    for i in range(1,num_chunk+1):
        tasks.append(request_json(f"{url_prices}?from={start_data}&till={start_data+delta}"))
        start_data+=delta
    if start_data<end_data:
        tasks.append(request_json(f"{url_prices}?from={start_data-delta}&till={end_data}"))

    res_prices = await asyncio.gather(*tasks)
    results = []

    for prices in res_prices:
        columns = prices[1]["history"]["columns"]
        close_index = columns.index("CLOSE")
        date_index = columns.index("TRADEDATE")
        for row in prices[1]["history"]["data"]:
            results.append([row[3], row[date_index], row[close_index]]) #Нужно добавлять список, а не строку

    


    with open(r"C:\Users\Администратор\Python\Asyncio\first_project\data_close_price.csv", 'a', encoding='utf-8', newline='') as file:
       writer = csv.writer(file)
       writer.writerow(["TICKER", "DATE", "CLOSE_PRICE"])
       writer.writerows(results)



def data_dividends(ticker):
    result = []
    url =  f"http://iss.moex.com/iss/securities/{ticker}/dividends.json"
    response = requests.get(url).json()

    for row in response["dividends"]["data"]:
        result.append([ticker, row[2], row[3]])
    

    with open(r"C:\Users\Администратор\Python\Asyncio\first_project\data_dividends.csv", 'a', encoding='utf-8') as file:
       writer = csv.writer(file)
       writer.writerows(result)




async def main():
    tasks_request = []
    async with tickers(r'C:\Users\Администратор\Python\Asyncio\first_project\tickers.txt') as file:
        while True:
            line = await asyncio.to_thread(file.readline)
            if not line:
                break
            ticker, _ = line.strip().split(" - ", 1)
            
            tasks_request.append(data(ticker))
            tasks_request.append(asyncio.to_thread(data_dividends, ticker))


    await asyncio.gather(*tasks_request)
        


if __name__ == "__main__":
    start_time = time.perf_counter()
    asyncio.run(main())
    print(f"\nAll done in {time.perf_counter() - start_time:.2f}")
