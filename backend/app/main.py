from fastapi import FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from pyarrow import ArrowInvalid

from app.api.routes import router
from app.api.graph_routes import router as graph_router
from app.api.forecast_routes import router as forecast_router
from app.api.streaming_routes import router as streaming_router

app = FastAPI(title='Smart Mobility API', version='1.1.0',
              description='Read-only 2026 seasonal Yellow Taxi demand analytics and historical October forecasts')
app.add_middleware(CORSMiddleware,
                   allow_origins=['http://127.0.0.1:5173', 'http://localhost:5173'],
                   allow_credentials=False, allow_methods=['GET'], allow_headers=['*'])
app.include_router(router, prefix='/api')
app.include_router(graph_router, prefix='/api')
app.include_router(forecast_router, prefix='/api')
app.include_router(streaming_router, prefix='/api')


@app.exception_handler(FileNotFoundError)
async def missing_dataset(_request: Request, _error: FileNotFoundError):
    return JSONResponse(status_code=503, content={'detail': 'Required processed dataset is unavailable'})


@app.exception_handler(ValueError)
async def invalid_dataset(_request: Request, error: ValueError):
    return JSONResponse(status_code=503, content={'detail': f'Processed dataset could not be read: {error}'})


@app.exception_handler(ArrowInvalid)
async def invalid_parquet(_request: Request, _error: ArrowInvalid):
    return JSONResponse(status_code=503, content={'detail': 'Required processed dataset is invalid or unreadable'})
