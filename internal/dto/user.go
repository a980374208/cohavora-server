// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package dto

// RegisterUserReq represents self-service or admin registration input for POST /admin/user/register.
type RegisterUserReq struct {
	Nickname string `json:"nickname"`
	Account  string `json:"account"`
	Password string `json:"password"`
	Email    string `json:"email,omitempty"`
	Phone    string `json:"phone,omitempty"`
}

// GetUsersInfoReq represents POST /user/get_users_info input.
type GetUsersInfoReq struct {
	UserIDs []string `json:"userIDs"`
}

// UserPublicInfo carries sanitized non-secret user profile fields returned by get_users_info.
type UserPublicInfo struct {
	UserID     string `json:"userID"`
	Nickname   string `json:"nickname"`
	Account    string `json:"account,omitempty"`
	FaceURL    string `json:"faceURL,omitempty"`
	AvatarURL  string `json:"avatarURL,omitempty"`
	Email      string `json:"email,omitempty"`
	Phone      string `json:"phone,omitempty"`
	EmployeeNo string `json:"employeeNo,omitempty"`
	JobTitle   string `json:"jobTitle,omitempty"`
	Signature  string `json:"signature,omitempty"`
	Status     int32  `json:"status,omitempty"`
}

// GetUsersInfoResp represents POST /user/get_users_info output.
type GetUsersInfoResp struct {
	UsersInfo []*UserPublicInfo `json:"usersInfo"`
}
