
from slimeweb import Slime
import asyncpg as pg
from datetime import datetime

from apscheduler.schedulers.asyncio import AsyncIOScheduler
from apscheduler.jobstores.base import JobLookupError
import os
import aiohttp


app = Slime(__file__)

DB_POOL =None
SCHEDULER = AsyncIOScheduler()
IS_LEADER=False


@app.route(path="/", method="GET")
def home(req, resp):
    return resp.plain("Hello World from slime")

@app.route(path="/data",method="GET")
async def random_data(req,resp):
    global DB_POOL
    results = await DB_POOL.fetch("select * from ticket")
    if results is not None:
        return resp.json({
            "data":[dict(row) for row in results],
            "timestamp": str(datetime.now())
        })
    return resp.json({})


@app.static_route(path="/heart",method="GET")
def heartbeat():
    return "ok"

@app.route(path="/leader",method="GET")
def who_leader(req,resp):
    return resp.plain(os.environ.get("LEADER_STATE","false"))



async def get_data():
    print("Task started @",str(datetime.now()))
    async with aiohttp.ClientSession() as client:
        data = await client.get(f"http://localhost:{os.environ.get('PORTY',3000)}/data",timeout=aiohttp.ClientTimeout(total=5))
    print("Received: ",await data.json())
    print("*"*5,"\n")

async def check_leader():
    print("Checking leader heart")
    try:
        async with aiohttp.ClientSession() as client:
            data = await client.get(os.environ.get("SLAVE_ENDPOINT")+"/heart",timeout=aiohttp.ClientTimeout(total=5))
            if await data.text()=="ok":
                print("INFO:","Leader is alive")
                return
            else:
                set_leader()
    except aiohttp.ClientConnectorError:
        print("INFO:","Leader died, promoting myself as a leader")
        set_leader()



def set_leader():
    global SCHEDULER
    os.environ["LEADER_STATE"]="true"
    print("INFO:","Im leader")
    SCHEDULER.add_job(
            get_data,
            trigger="interval",
            # minutes=2
            seconds=5,
            id="poller_id_1"
    )
    SCHEDULER.add_job(
            get_data,
            trigger="interval",
            minutes=4.30,
            id="poller_id_2"
    )
    try:
        SCHEDULER.remove_job("check_leader_heart")  
    except JobLookupError:
        pass


async def check_leader_exist():
    try:
        print("INFO:","Slave endpoint",os.environ.get("SLAVE_ENDPOINT")+"/leader")
        async with aiohttp.ClientSession() as client:
            print("INFO:","Checking leader is taken?")
            data = await client.get(os.environ.get("SLAVE_ENDPOINT")+"/leader",timeout=aiohttp.ClientTimeout(total=5))
            return await data.text()
    except aiohttp.ClientConnectorError:
        return "false"

def set_not_leader():
    global SCHEDULER
    print("INFO:","Not a leader, checking leader heart")
    SCHEDULER.add_job(
        check_leader,
        trigger="interval",
        seconds=15,
        id="check_leader_heart"
    )


@app.start()
async def init_server():
    global DB_POOL,SCHEDULER
    print("INFO:","Creating DB pool")
    DB_POOL = await pg.create_pool(
        user="postgres",
        password="root",
        database="postgres",
        host="127.0.0.1",
        port=5432,
        min_size= 1,
        max_size=4
    )
    print("INFO:","DB pool is created")
    if os.environ.get("LEADER_STATE","false") == "true":        
        leader_exist = await check_leader_exist()
        if leader_exist=="true":
            print("INFO:","Leader position is taken")
            set_not_leader()
        else:
            set_leader()
    else:
        set_not_leader()
        
    SCHEDULER.start()
    print("Poller job has been started")

if __name__ == "__main__":
    app.serve(dev=True,port=int(os.environ.get("PORTY",3000)))
