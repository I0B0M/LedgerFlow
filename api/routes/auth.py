from fastapi import APIRouter, HTTPException, status
from api.schemas.schemas import TokenRequest, TokenResponse
from api.middleware.auth import DEMO_USERS, create_access_token

router = APIRouter(prefix="/auth", tags=["Auth"])


@router.post(
    "/token",
    response_model=TokenResponse,
    summary="Obtain JWT access token",
    description="Returns a Bearer token. Use credentials: admin / ledgerflow123",
)
async def login(payload: TokenRequest):
    expected_password = DEMO_USERS.get(payload.username)
    if expected_password is None or expected_password != payload.password:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid credentials",
        )
    token = create_access_token(payload.username)
    return TokenResponse(access_token=token)
