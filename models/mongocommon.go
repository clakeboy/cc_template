package models

import (
	"context"
	"time"

	"github.com/clakeboy/golib/utils"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

type MongoModel interface {
	CollName() string
}

func NewMongoModel[T MongoModel](coll *mongo.Collection) *MongoCommonModel[T] {
	return &MongoCommonModel[T]{
		Collection: coll,
	}
}

type MongoCommonModel[T any] struct {
	*mongo.Collection
}

// 返回 objectId 的对像
func (mc *MongoCommonModel[T]) GetById(_id string) (*T, error) {
	id, err := bson.ObjectIDFromHex(_id)
	if err != nil {
		return nil, err
	}
	row := new(T)
	err = mc.FindOne(context.TODO(), bson.M{"_id": id}).Decode(row)
	if err != nil {
		return nil, err
	}
	return row, nil
}

// 查询结棍集，返回结果和总数
func (mc *MongoCommonModel[T]) Query(page, number int64, filter bson.M, sort bson.M) (*QueryResult[T], error) {
	count, err := mc.CountDocuments(context.Background(), filter)
	if err != nil {
		return nil, err
	}
	skip := ((page - 1) * number)
	cur, err := mc.Find(context.Background(), filter,
		options.Find().SetLimit(number).SetSkip(skip).SetSort(utils.YN(sort != nil, sort, bson.M{"_id": -1})))
	if err != nil {
		return nil, err
	}
	defer cur.Close(context.TODO())
	var list []*T
	for cur.Next(context.TODO()) {
		tmp := new(T)
		err = cur.Decode(tmp)
		if err != nil {
			return nil, err
		}
		list = append(list, tmp)
	}
	return &QueryResult[T]{
		List:  list,
		Count: int(count),
	}, nil
}

// 返回结果列表
func (mc *MongoCommonModel[T]) List(page, number int64, filter bson.M, sort bson.M) ([]*T, error) {
	skip := ((page - 1) * number)
	cur, err := mc.Find(context.Background(), filter,
		options.Find().SetLimit(number).SetSkip(skip).SetSort(utils.YN(sort != nil, sort, bson.M{"_id": -1})))
	if err != nil {
		return nil, err
	}
	defer cur.Close(context.TODO())
	var list []*T
	for cur.Next(context.TODO()) {
		tmp := new(T)
		err = cur.Decode(tmp)
		if err != nil {
			return nil, err
		}
		list = append(list, tmp)
	}
	return list, nil
}

// 返回一个带30秒 timeout 的 context
func (mc *MongoCommonModel[T]) Ctx() (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), 30*time.Second)
}
