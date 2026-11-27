package types

import (
	"encoding/binary"
	"errors"

	"github.com/evrblk/monstera/cluster"
)

type Read1Request struct {
	Field string
}

func (r *Read1Request) MarshalBinary() ([]byte, error) {
	return []byte(r.Field), nil
}

func (r *Read1Request) UnmarshalBinary(data []byte) error {
	r.Field = string(data)
	return nil
}

func (r *Read1Request) ShardKey() cluster.ShardKey {
	return cluster.ShardKey(binary.BigEndian.Uint32([]byte(r.Field)[:4]))
}

func (r *Read1Request) Validate() error {
	return nil
}

type Read1Response struct {
	Field string
}

func (r *Read1Response) MarshalBinary() ([]byte, error) {
	return []byte(r.Field), nil
}

func (r *Read1Response) UnmarshalBinary(data []byte) error {
	r.Field = string(data)
	return nil
}

type Read2Request struct {
	Field string
}

func (r *Read2Request) MarshalBinary() ([]byte, error) {
	return []byte(r.Field), nil
}

func (r *Read2Request) UnmarshalBinary(data []byte) error {
	r.Field = string(data)
	return nil
}

func (r *Read2Request) Validate() error {
	return nil
}

type Read2Response struct {
	Field string
}

func (r *Read2Response) MarshalBinary() ([]byte, error) {
	return []byte(r.Field), nil
}

func (r *Read2Response) UnmarshalBinary(data []byte) error {
	r.Field = string(data)
	return nil
}

type Read3Request struct {
	Field string
}

func (r *Read3Request) MarshalBinary() ([]byte, error) {
	return []byte(r.Field), nil
}

func (r *Read3Request) UnmarshalBinary(data []byte) error {
	r.Field = string(data)
	return nil
}

func (r *Read3Request) ShardKey() cluster.ShardKey {
	return cluster.ShardKey(binary.BigEndian.Uint32([]byte(r.Field)[:4]))
}

func (r *Read3Request) Validate() error {
	return nil
}

type Read3Response struct {
	Field string
}

func (r *Read3Response) MarshalBinary() ([]byte, error) {
	return []byte(r.Field), nil
}

func (r *Read3Response) UnmarshalBinary(data []byte) error {
	r.Field = string(data)
	return nil
}

type Update1Request struct {
	Field string
}

func (r *Update1Request) MarshalBinary() ([]byte, error) {
	return []byte(r.Field), nil
}

func (r *Update1Request) UnmarshalBinary(data []byte) error {
	r.Field = string(data)
	return nil
}

func (r *Update1Request) ShardKey() cluster.ShardKey {
	return cluster.ShardKey(binary.BigEndian.Uint32([]byte(r.Field)[:4]))
}

func (r *Update1Request) Validate() error {
	return nil
}

type Update1Response struct {
	Field string
}

func (r *Update1Response) MarshalBinary() ([]byte, error) {
	return []byte(r.Field), nil
}

func (r *Update1Response) UnmarshalBinary(data []byte) error {
	r.Field = string(data)
	return nil
}

type Update2Request struct {
	Field string
}

func (r *Update2Request) MarshalBinary() ([]byte, error) {
	return []byte(r.Field), nil
}

func (r *Update2Request) UnmarshalBinary(data []byte) error {
	r.Field = string(data)
	return nil
}

// Validate rejects the field value "invalid", so tests can exercise request
// validation.
func (r *Update2Request) Validate() error {
	if r.Field == "invalid" {
		return errors.New("invalid field")
	}
	return nil
}

type Update2Response struct {
	Field string
}

func (r *Update2Response) MarshalBinary() ([]byte, error) {
	return []byte(r.Field), nil
}

func (r *Update2Response) UnmarshalBinary(data []byte) error {
	r.Field = string(data)
	return nil
}
