package httpapi

import "lab4/internal/auth"

// Aliases keep the Part 1 API stable while both transports share validation.
type Credential = auth.Credential
type Tokens = auth.Tokens

var LoadTokens = auth.LoadTokens
